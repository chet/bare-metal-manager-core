/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Persisted boot-order reconciliation against the iLO HTTP endpoints.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axum::response::IntoResponse;
use bmc_mock::injection::{Action, InjectionStore, Rule, Selector};
use bmc_mock::test_support::{AnsweredWrite, host_router_with_auth, record_writes, serve_https};
use bmc_platform::IpAddressFamily;
use carbide_machine_controller::context::MachineStateHandlerServices;
use model::machine::{IloBootOrderRecovery, StableHostMachine};
use model::predicted_machine_interface::NewPredictedMachineInterface;
use serde_json::json;

use super::*;

const SYSTEM: &str = "/redfish/v1/Systems/1";
const OPTIONS: &str = "/redfish/v1/Systems/1/BootOptions";

/// Faults occur at the HTTP boundary. The mock owns the persistent order,
/// including writes whose response never reaches the caller.
struct IloFirmware {
    _server: bmc_mock::CombinedServer,
    port: u16,
    churn: Arc<AtomicBool>,
    lose_response: Arc<AtomicBool>,
    refuse: Arc<AtomicBool>,
    injection: Arc<InjectionStore>,
    scans: Arc<AtomicUsize>,
    writes: Arc<Mutex<Vec<AnsweredWrite>>>,
}

impl IloFirmware {
    fn new(mac: MacAddress, family: IpAddressFamily) -> Self {
        let (router, state) = host_router_with_auth(bmc_mock::HardwareType::HpeProliantDl380aGen11);
        state
            .account_service_state
            .change_factory_default_password("test-password");
        let merge = |path: &str, body| {
            state.injection.upsert(Rule {
                id: path.into(),
                selector: Selector::OdataId(path.into()),
                action: Action::JsonMerge(body),
                remaining: None,
            });
        };
        // Both entries belong to the desired NIC; only the second uses its
        // provisioning family. The BIOS is already set for either family.
        let paths = match family {
            IpAddressFamily::Ipv4 => ["IPv6(::)", "IPv4(0.0.0.0)"],
            IpAddressFamily::Ipv6 => ["IPv4(0.0.0.0)", "IPv6(::)"],
        };
        let compact = mac.to_string().replace(':', "");
        for (reference, stack) in ["Boot0000", "Boot0001"].into_iter().zip(paths) {
            merge(
                &format!("{OPTIONS}/{reference}"),
                json!({
                    "BootOptionEnabled": true, "BootOptionReference": reference,
                    "UefiDevicePath": format!("MAC({compact},0x1)/{stack}/Uri()")
                }),
            );
        }
        // The mock supplies EMSConsole, but the iLO BIOS registry and the
        // native console driver use EmsConsole. Start with the console ready.
        merge(
            &format!("{SYSTEM}/Bios"),
            json!({"Attributes":{
                "PrebootNetworkEnvPolicy":"Auto","Ipv6ConfigPolicy":"Automatic","EmsConsole":"Virtual"
            }}),
        );
        merge(SYSTEM, json!({"@odata.etag":"\"order-1\""}));
        let churn = Arc::new(AtomicBool::new(false));
        let lose_response = Arc::new(AtomicBool::new(false));
        let refuse = Arc::new(AtomicBool::new(false));
        let scans = Arc::new(AtomicUsize::new(0));
        let fault_layer = {
            let churn = Arc::clone(&churn);
            let alternate = Arc::new(AtomicBool::new(false));
            let lose_response = Arc::clone(&lose_response);
            let refuse = Arc::clone(&refuse);
            let scans = Arc::clone(&scans);
            let injection = state.injection.clone();
            axum::middleware::from_fn(
                move |req: axum::extract::Request, next: axum::middleware::Next| {
                    let path = req.uri().path().trim_end_matches('/');
                    let read = req.method() == http::Method::GET;
                    let read_system = read && path == SYSTEM;
                    if read && path == OPTIONS {
                        scans.fetch_add(1, Ordering::Relaxed);
                    }
                    if read_system
                        && churn.load(Ordering::Relaxed)
                        && alternate.fetch_xor(true, Ordering::Relaxed)
                    {
                        // Change an unrelated position on every other individual
                        // System GET. Both candidate snapshots still target Boot0001.
                        injection.upsert(Rule {
                            id: "moving-order".into(),
                            selector: Selector::OdataId(SYSTEM.into()),
                            action: Action::JsonMerge(
                                json!({"Boot":{"BootOrder":["Boot0000","Boot0001","BootFFFE"]}}),
                            ),
                            remaining: Some(1),
                        });
                    }
                    let patch = req.method() == http::Method::PATCH && path == SYSTEM;
                    let refuse = patch && refuse.swap(false, Ordering::Relaxed);
                    let lose_response = patch && lose_response.swap(false, Ordering::Relaxed);
                    async move {
                        if refuse {
                            return (
                                http::StatusCode::BAD_REQUEST,
                                axum::Json(json!({
                                    "error":{"code":"iLO.2.15.UnableToModifyDuringSystemPOST"}
                                })),
                            )
                                .into_response();
                        }
                        let mut response = next.run(req).await;
                        if read_system {
                            response
                                .headers_mut()
                                .insert(http::header::ETAG, "\"order-1\"".parse().unwrap());
                        }
                        if lose_response {
                            assert!(
                                response.status().is_success(),
                                "firmware must accept the write first"
                            );
                            return http::Response::builder()
                                .header("content-length", "10")
                                .body(axum::body::Body::from_stream(futures::stream::once(
                                    async {
                                        Err::<axum::body::Bytes, _>(std::io::Error::other(
                                            "response lost",
                                        ))
                                    },
                                )))
                                .unwrap();
                        }
                        response
                    }
                },
            )
        };
        let (router, writes) = record_writes(router.layer(fault_layer));
        let (server, url) = serve_https("ilo-order-recovery", router);
        Self {
            _server: server,
            port: url.port().unwrap(),
            churn,
            lose_response,
            refuse,
            injection: state.injection,
            scans,
            writes,
        }
    }

    /// Authentication is not a firmware change. Count all other writes so a
    /// reset or policy update on either the System or Manager cannot hide.
    fn effects(&self) -> (usize, usize) {
        let writes = self.writes.lock().unwrap();
        let writes = writes
            .iter()
            .filter(|w| !w.path.starts_with("/redfish/v1/SessionService/Sessions"));
        let order = writes
            .clone()
            .filter(|w| w.path.trim_end_matches('/') == SYSTEM && w.method == http::Method::PATCH)
            .count();
        (order, writes.count() - order)
    }
}

/// Supply a real transport for the chosen backend. Other controller services
/// stay those of the isolated database fixture.
#[derive(Clone, Copy)]
enum Backend {
    Legacy,
    Native,
}

fn services(
    env: &TestEnv,
    firmware: &IloFirmware,
    backend: Backend,
) -> MachineStateHandlerServices {
    let mut services = env.machine_state_handler_services();
    let credentials = Arc::new(
        carbide_secrets::test_support::credentials::TestCredentialManager::new(
            carbide_secrets::credentials::Credentials::new(
                bmc_mock::DUMMY_FACTORY_USERNAME,
                "test-password",
            ),
        ),
    );
    let route = Arc::new(arc_swap::ArcSwap::from_pointee(Some(
        carbide_utils::HostPortPair::HostAndPort("127.0.0.1".into(), firmware.port),
    )));
    services.bmc_connector = match backend {
        Backend::Legacy => {
            let (pool, _) = carbide_redfish::libredfish::new_pool_with_direct(
                credentials,
                libredfish::RedfishClientPool::builder()
                    .danger_accept_invalid_certs()
                    .build()
                    .unwrap(),
                route,
                services.instrumentation.clone(),
            );
            bmc_backend::BmcConnector::Libredfish(pool)
        }
        Backend::Native => {
            let pool = carbide_redfish::nv_redfish::new_pool(route);
            let drivers = bmc_runtime::DriverConnector::new(
                bmc_runtime::DriverPools {
                    routed: pool.clone(),
                    direct: pool,
                },
                credentials,
                "hpe-order-test",
                bmc_drivers::rules_with_overrides([]).unwrap(),
                services.ipmi_tool.clone(),
                services.instrumentation.clone(),
            )
            .unwrap();
            bmc_backend::BmcConnector::Drivers(Arc::new(drivers))
        }
    };
    // An initial attempt is allowed, but not a retry. This distinguishes a
    // verified, already-applied change from a refusal at the same write count.
    let mut site_config = env.config.machine_state_handler_site_config();
    site_config.machine_state_controller.max_bios_config_retries = 0;
    services.site_config = Arc::new(site_config);
    services
}

/// Enter the Ready reconciliation stage directly: prerequisite network
/// observation and target resolution are already covered by their own tests.
async fn prepare(env: &TestEnv, family: IpAddressFamily) -> (TestManagedHost, IloFirmware) {
    let mh = create_managed_host(env).await;
    set_host_hardware_vendor(env, &mh, "HPE").await;
    let target = set_pending_boot_interface(env, &mh).await;
    let mac = target.value.mac_address();
    if family == IpAddressFamily::Ipv6 {
        env.api
            .create_network_segment(Request::new(rpc::forge::NetworkSegmentCreationRequest {
                name: "uefi-network".into(),
                segment_type: rpc::forge::NetworkSegmentType::HostInband as i32,
                prefixes: vec![rpc::forge::NetworkPrefix {
                    prefix: "2001:db8:7173::/64".into(),
                    dhcpv6_link_address: Some("2001:db8:7173::1".into()),
                    ..Default::default()
                }],
                ..Default::default()
            }))
            .await
            .unwrap();
    }
    let mut tx = env.db_txn().await;
    if family == IpAddressFamily::Ipv6 {
        db::predicted_machine_interface::create(
            NewPredictedMachineInterface {
                machine_id: &mh.id.into(),
                mac_address: mac,
                expected_network_segment_type: NetworkSegmentType::HostInband,
                boot_interface_id: None,
                primary_interface: false,
            },
            tx.as_mut(),
        )
        .await
        .unwrap();
    }
    let host_ip = mh.host().bmc_ip(&mut tx).await.unwrap();
    // The fixture host initially has Dell inventory. Drive the same driver
    // selection and resource addresses that Site Explorer would provide on HPE.
    let mut endpoint = db::explored_endpoints::find_by_ips(tx.as_mut(), vec![host_ip])
        .await
        .unwrap()
        .pop()
        .unwrap();
    endpoint
        .report
        .service_root
        .get_or_insert_with(Default::default)
        .vendor = Some("HPE".into());
    endpoint.report.systems[0].id = "1".into();
    endpoint.report.managers[0].id = "1".into();
    assert_eq!(
        db::explored_endpoints::try_update(
            host_ip,
            endpoint.report_version,
            &endpoint.report,
            endpoint.waiting_for_explorer_refresh,
            tx.as_mut()
        )
        .await
        .unwrap(),
        db::ConditionalWrite::Applied(())
    );
    tx.commit().await.unwrap();
    let state = ManagedHostState::BootConfiguring {
        desired_version: target.version,
        desired_boot_interface: target.value,
        post_lock_verification_retry_count: 0,
        boot_config_state: ReadyBootConfigState::SetBootOrder {
            set_boot_order_info: SetBootOrderInfo {
                set_boot_order_jid: None,
                set_boot_order_state: SetBootOrderState::SetBootOrder,
                retry_count: 0,
                ilo_recovery: None,
            },
        },
    };
    // Older than the 30-minute order deadline but inside the independent
    // 90-minute Ready cleanup deadline. Discovery starts its own clock.
    set_host_controller_state_stuck_in(env, mh.host().id, &state, 40).await;
    (mh, IloFirmware::new(mac, family))
}

/// Run one tick, without fast requeue, then return what was committed.
async fn iteration(
    env: &TestEnv,
    mh: &TestManagedHost,
    services: &MachineStateHandlerServices,
) -> Box<StableHostMachine> {
    common::api_fixtures::network_configured(env, &mh.dpu_ids).await;
    let mut controller = state_controller::controller::StateController::<
        carbide_machine_controller::io::MachineStateControllerIO,
    >::builder()
    .database(
        env.pool.clone(),
        env.api.work_lock_manager_handle.clone(),
        &env.api.instrumentation,
    )
    .processor_id(uuid::Uuid::new_v4().to_string())
    .services(Arc::new(services.clone()))
    .state_handler(Arc::new(env.machine_state_handler.clone()))
    .io(Arc::new(
        carbide_machine_controller::io::MachineStateControllerIO {
            host_health: env.config.host_health,
            sla_config: model::machine::slas::MachineSlaConfig::new(
                env.config.machine_state_controller.failure_retry_time,
            ),
        },
    ))
    .build_for_manual_iterations(tokio_util::sync::CancellationToken::new())
    .unwrap();
    controller.run_single_iteration_ext(false).await;
    mh.host().db_machine(&env.pool).await
}

fn saved_order(host: &StableHostMachine) -> &SetBootOrderInfo {
    let ManagedHostState::BootConfiguring {
        boot_config_state:
            ReadyBootConfigState::SetBootOrder {
                set_boot_order_info,
            },
        ..
    } = host.current_state()
    else {
        panic!(
            "unexpected persisted stage: {:?}; outcome: {:?}",
            host.current_state(),
            host.controller_state_outcome
        );
    };
    set_boot_order_info
}

/// A pre-PATCH race on an IPv4 HPE is neither a write attempt nor a reason
/// to restart. A later stable snapshot must still be allowed to promote the NIC.
#[crate::sqlx_test]
async fn ipv4_discovery_churn_then_recovery(pool: sqlx::PgPool) {
    let env = create_test_env(pool).await;
    let (mh, firmware) = prepare(&env, IpAddressFamily::Ipv4).await;
    let services = services(&env, &firmware, Backend::Legacy);
    let reboot = mh
        .host()
        .db_machine(&env.pool)
        .await
        .status
        .last_reboot_requested;
    firmware.churn.store(true, Ordering::Relaxed);
    let waiting = iteration(&env, &mh, &services).await;
    assert!(matches!(
        saved_order(&waiting).ilo_recovery,
        Some(IloBootOrderRecovery::Discover {
            write_attempts: 0,
            ..
        })
    ));
    assert_eq!(saved_order(&waiting).retry_count, 0);
    // The status check and both setter discovery attempts reached BootOptions.
    assert!(firmware.scans.load(Ordering::Relaxed) >= 3);
    assert_eq!(firmware.effects(), (0, 0));
    assert_eq!(waiting.status.last_reboot_requested, reboot);

    firmware.churn.store(false, Ordering::Relaxed);
    let attempted = iteration(&env, &mh, &services).await;
    assert!(matches!(
        saved_order(&attempted).ilo_recovery,
        Some(IloBootOrderRecovery::ReadBack {
            write_attempts: 1,
            ..
        })
    ));
    assert_eq!(firmware.effects(), (1, 0));
    assert_eq!(attempted.status.last_reboot_requested, reboot);
}

/// The native client loses the response *after* the firmware has committed.
/// A new controller must read back the IPv6 order before enforcing its cap.
#[crate::sqlx_test]
async fn ipv6_applied_write_with_lost_response(pool: sqlx::PgPool) {
    let env = create_test_env(pool).await;
    let (mh, firmware) = prepare(&env, IpAddressFamily::Ipv6).await;
    let services = services(&env, &firmware, Backend::Native);
    let reboot = mh
        .host()
        .db_machine(&env.pool)
        .await
        .status
        .last_reboot_requested;
    firmware.lose_response.store(true, Ordering::Relaxed);

    let attempted = iteration(&env, &mh, &services).await;
    let order = saved_order(&attempted);
    assert_eq!(
        order.set_boot_order_state,
        SetBootOrderState::CheckBootOrder
    );
    assert!(matches!(
        order.ilo_recovery,
        Some(IloBootOrderRecovery::ReadBack {
            write_attempts: 1,
            ..
        })
    ));
    assert_eq!(firmware.effects(), (1, 0));
    assert_eq!(attempted.status.last_reboot_requested, reboot);

    let previous_scans = firmware.scans.load(Ordering::Relaxed);
    let verified = iteration(&env, &mh, &services).await;
    assert!(
        matches!(
            verified.current_state(),
            ManagedHostState::BootConfiguring {
                boot_config_state: ReadyBootConfigState::LockHost {
                    post_lock_action: None,
                    ..
                },
                ..
            }
        ),
        "unexpected state after readback: {:?}; {:?}",
        verified.current_state(),
        verified.controller_state_outcome
    );
    assert!(firmware.scans.load(Ordering::Relaxed) > previous_scans);
    assert_eq!(firmware.effects(), (1, 0));
    assert_eq!(verified.status.last_reboot_requested, reboot);
}

/// An iLO that refuses the PATCH during POST does not need a reset. It
/// still gets an observation window; a confirmed mismatch after that window
/// routes Ready through its normal cleanup and manual-intervention path.
#[crate::sqlx_test]
async fn ipv6_refused_order_is_observed_before_parking(pool: sqlx::PgPool) {
    let env = create_test_env(pool).await;
    let (mh, firmware) = prepare(&env, IpAddressFamily::Ipv6).await;
    let services = services(&env, &firmware, Backend::Legacy);
    let reboot = mh
        .host()
        .db_machine(&env.pool)
        .await
        .status
        .last_reboot_requested;
    firmware.refuse.store(true, Ordering::Relaxed);
    let attempted = iteration(&env, &mh, &services).await;
    assert!(matches!(
        saved_order(&attempted).ilo_recovery,
        Some(IloBootOrderRecovery::ReadBack {
            write_attempts: 1,
            ..
        })
    ));
    assert_eq!(firmware.effects(), (1, 0));
    assert_eq!(attempted.status.last_reboot_requested, reboot);

    let waiting = iteration(&env, &mh, &services).await;
    assert_eq!(waiting.current_state(), attempted.current_state());
    assert!(
        matches!(&waiting.controller_state_outcome, Some(PersistentStateHandlerOutcome::Wait { reason, .. })
        if reason.contains("boot-order write"))
    );
    assert_eq!(firmware.effects(), (1, 0));
    assert_eq!(waiting.status.last_reboot_requested, reboot);

    // Only the persisted write deadline expires; the outer state is fresh.
    let mut expired = waiting.current_state().clone();
    let ManagedHostState::BootConfiguring {
        boot_config_state:
            ReadyBootConfigState::SetBootOrder {
                set_boot_order_info,
            },
        ..
    } = &mut expired
    else {
        unreachable!()
    };
    let Some(IloBootOrderRecovery::ReadBack { attempted_at, .. }) =
        &mut set_boot_order_info.ilo_recovery
    else {
        unreachable!()
    };
    *attempted_at = Utc::now() - Duration::hours(1);
    set_host_controller_state_stuck_in(&env, mh.host().id, &expired, 0).await;
    let previous_scans = firmware.scans.load(Ordering::Relaxed);
    let capped = iteration(&env, &mh, &services).await;
    assert!(
        matches!(capped.current_state(), ManagedHostState::BootConfiguring {
        boot_config_state: ReadyBootConfigState::LockHost { post_lock_action: Some(ReadyBootConfigPostLockAction::Convergence { failure }), .. }, ..
    } if failure.contains("1 write attempt")),
        "unexpected state after refusal: {:?}; {:?}",
        capped.current_state(),
        capped.controller_state_outcome
    );
    assert!(firmware.scans.load(Ordering::Relaxed) > previous_scans);
    assert_eq!(firmware.effects(), (1, 0));
    assert_eq!(capped.status.last_reboot_requested, reboot);
}

/// A final IPv6 read first attempted well into lockdown restoration still
/// gets a full read window. Inability to observe is neither drift nor proof.
#[crate::sqlx_test]
async fn ipv6_unreadable_final_order_uses_its_own_deadline(pool: sqlx::PgPool) {
    let env = create_test_env(pool).await;
    let (mh, firmware) = prepare(&env, IpAddressFamily::Ipv6).await;
    let services = services(&env, &firmware, Backend::Legacy);
    let host = mh.host().db_machine(&env.pool).await;
    assert!(!host.host_profile.disable_lockdown);
    let desired = host.pending_boot_interface_config_version().unwrap();
    let reboot = host.status.last_reboot_requested;
    let mut state = host.current_state().clone();
    let ManagedHostState::BootConfiguring {
        boot_config_state, ..
    } = &mut state
    else {
        unreachable!()
    };
    let security_budget = Duration::from_std(model::machine::slas::BOOT_CONFIGURING).unwrap();
    let age = security_budget - Duration::minutes(3);
    let security_start = Utc::now() - age;
    *boot_config_state = ReadyBootConfigState::LockHost {
        post_lock_action: None,
        recovery: Some(ReadyBootLockdownRecovery {
            started_at: security_start,
            full_policy_required: false,
            final_inspection_started_at: None,
        }),
    };
    set_host_controller_state_stuck_in(&env, mh.host().id, &state, age.num_minutes()).await;
    firmware.injection.upsert(Rule {
        id: "unreadable-options".into(),
        selector: Selector::OdataId(OPTIONS.into()),
        action: Action::Status(400),
        remaining: None,
    });

    let first = iteration(&env, &mh, &services).await;
    fn progress(state: &mut ManagedHostState) -> &mut ReadyBootLockdownRecovery {
        match state {
            ManagedHostState::BootConfiguring {
                boot_config_state:
                    ReadyBootConfigState::LockHost {
                        post_lock_action: None,
                        recovery: Some(recovery),
                    },
                post_lock_verification_retry_count: 0,
                ..
            } => recovery,
            other => panic!("expected persisted final read in LockHost: {other:?}"),
        }
    }
    let mut expired = first.current_state().clone();
    assert_eq!(progress(&mut expired).started_at, security_start);
    assert!(progress(&mut expired).final_inspection_started_at.unwrap() > security_start);
    assert_eq!(first.pending_boot_interface_config_version(), Some(desired));
    assert_eq!(firmware.effects(), (0, 0));

    // The old security deadline expires first. With iLO reporting partial
    // lockdown, neither inspecting the order nor repairing policy is safe.
    progress(&mut expired).started_at = Utc::now() - security_budget - Duration::minutes(1);
    set_host_controller_state_stuck_in(&env, mh.host().id, &expired, 0).await;
    let drifted = firmware.injection.upsert(Rule {
        id: "partial-lockdown".into(),
        selector: Selector::OdataId("/redfish/v1/Managers/1".into()),
        action: Action::JsonMerge(json!({"Oem":{"Hpe":{"VirtualNICEnabled":true}}})),
        remaining: None,
    });
    let before = firmware.scans.load(Ordering::Relaxed);
    let unverified = iteration(&env, &mh, &services).await;
    assert_eq!(unverified.current_state(), &expired);
    assert!(
        matches!(&unverified.controller_state_outcome, Some(PersistentStateHandlerOutcome::Error { err, .. })
        if err.contains("manual intervention required")),
        "{:?}",
        unverified.controller_state_outcome
    );
    assert_eq!(firmware.scans.load(Ordering::Relaxed), before);
    assert_eq!(unverified.status.last_reboot_requested, reboot);
    assert_eq!(firmware.effects(), (0, 0));

    // iLO now confirms full lockdown on a fresh read. Only the final read's
    // still-open window applies; a failed BootOptions GET does not park Ready.
    assert!(firmware.injection.delete(&drifted));
    let retrying = iteration(&env, &mh, &services).await;
    assert_eq!(retrying.current_state(), &expired);
    assert!(firmware.scans.load(Ordering::Relaxed) > before);
    assert_eq!(
        retrying.pending_boot_interface_config_version(),
        Some(desired)
    );
    assert_eq!(firmware.effects(), (0, 0));
    assert_eq!(retrying.status.last_reboot_requested, reboot);

    // A final fresh read at its own deadline can now park the pending target.
    progress(&mut expired).final_inspection_started_at = Some(
        Utc::now()
            - services
                .site_config
                .machine_state_controller
                .polling_bios_setup_stuck_threshold
            - Duration::seconds(1),
    );
    set_host_controller_state_stuck_in(&env, mh.host().id, &expired, 0).await;
    let previous_scans = firmware.scans.load(Ordering::Relaxed);
    let parked = iteration(&env, &mh, &services).await;
    assert!(
        matches!(parked.current_state(), ManagedHostState::BootConfiguring {
        boot_config_state: ReadyBootConfigState::Failed { failure }, post_lock_verification_retry_count: 0, ..
    } if failure.contains("Could not verify IPv6 HTTP boot")),
        "unexpected final-read outcome: {:?}; {:?}",
        parked.current_state(),
        parked.controller_state_outcome
    );
    assert!(firmware.scans.load(Ordering::Relaxed) > previous_scans);
    assert_eq!(
        parked.pending_boot_interface_config_version(),
        Some(desired)
    );
    assert_eq!(parked.status.last_reboot_requested, reboot);
    assert_eq!(firmware.effects(), (0, 0));
}

/// A visible secure-boot mismatch cannot authorize the commissioning write
/// (which also clears the TPM) while iLO's BIOS policy is unreadable.
#[crate::sqlx_test]
async fn ipv6_unreadable_bios_blocks_apply_despite_secure_boot_drift(pool: sqlx::PgPool) {
    let env = create_test_env(pool).await;
    let (mh, firmware) = prepare(&env, IpAddressFamily::Ipv6).await;
    let services = services(&env, &firmware, Backend::Native);
    let host = mh.host().db_machine(&env.pool).await;
    let reboot = host.status.last_reboot_requested;
    let mut state = host.current_state().clone();
    let ManagedHostState::BootConfiguring {
        boot_config_state, ..
    } = &mut state
    else {
        unreachable!()
    };
    *boot_config_state = ReadyBootConfigState::ConfigureBios { retry_count: 0 };
    // Older than the BIOS observation window, with no past read attempt.
    set_host_controller_state_stuck_in(&env, mh.host().id, &state, 40).await;
    let secure_boot = firmware.injection.upsert(Rule {
        id: "enabled-secure-boot".into(),
        selector: Selector::OdataId(format!("{SYSTEM}/SecureBoot")),
        action: Action::JsonMerge(
            json!({"SecureBootEnable":true,"SecureBootCurrentBoot":"Enabled"}),
        ),
        remaining: None,
    });
    let unreadable = firmware.injection.upsert(Rule {
        id: "failed-bios-read".into(),
        selector: Selector::Path {
            method: Some("GET".into()),
            glob: format!("{SYSTEM}/Bios"),
        },
        action: Action::Status(400),
        remaining: Some(1),
    });

    let before = Utc::now();
    let waiting = iteration(&env, &mh, &services).await;
    let mut deadline = waiting.current_state().clone();
    let ManagedHostState::BootConfiguring {
        boot_config_state:
            ReadyBootConfigState::WaitingForBiosJob {
                bios_config_info:
                    BiosConfigInfo {
                        bios_job_id: None,
                        retry_count: 0,
                        bios_config_state:
                            BiosConfigState::AwaitingIloIpv6BiosReadback { started_at },
                    },
            },
        ..
    } = &mut deadline
    else {
        panic!(
            "unexpected state after unreadable BIOS: {:?}; {:?}",
            waiting.current_state(),
            waiting.controller_state_outcome
        )
    };
    assert!(*started_at >= before);
    assert!(
        !firmware
            .injection
            .list()
            .iter()
            .any(|rule| rule.id == unreadable),
        "required BIOS read must have consumed the injected failure"
    );
    assert_eq!(firmware.effects(), (0, 0));
    assert_eq!(waiting.status.last_reboot_requested, reboot);

    // Firmware now reports the whole policy active. Once the read deadline
    // expires, its fresh positive result must still beat escalation or apply.
    assert!(firmware.injection.delete(&secure_boot));
    *started_at = Utc::now()
        - services
            .site_config
            .machine_state_controller
            .polling_bios_setup_stuck_threshold
        - Duration::seconds(1);
    set_host_controller_state_stuck_in(&env, mh.host().id, &deadline, 0).await;
    let verified = iteration(&env, &mh, &services).await;
    assert!(
        matches!(
            verified.current_state(),
            ManagedHostState::BootConfiguring {
                boot_config_state: ReadyBootConfigState::PollingBiosSetup { retry_count: 0 },
                ..
            }
        ),
        "unexpected BIOS verification: {:?}; {:?}",
        verified.current_state(),
        verified.controller_state_outcome
    );
    assert_eq!(firmware.effects(), (0, 0));
    assert_eq!(verified.status.last_reboot_requested, reboot);
}
