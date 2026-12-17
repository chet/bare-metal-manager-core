/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

use async_trait::async_trait;
use bmc_platform::{
    BiosAttributePattern, BootInterfaceSelector, BootOrder, BootOrderStatus, CurrentBootOrder,
    DriverOutcome, FixedBiosSettings, HpeBootOrder, IpAddressFamily, OpCx, PlatformError,
    hpe_http_boot_option_matches_for_family,
};
use mac_address::MacAddress;
use nv_redfish::computer_system::ComputerSystemUpdate;
use nv_redfish::core::{Bmc, NavProperty, ODataId};
use nv_redfish::oem::hpe::server_boot_settings::HpeServerBootSettingsUpdate;
use nv_redfish::schema::computer_system::{
    BootSource, BootUpdate, ComputerSystem as ComputerSystemSchema,
};
use serde_json::json;

use crate::boot_order::standard::StandardBootOrder;
use crate::boot_order::support::{RedfishBootOrderExt as _, resolved_boot_order};
use crate::resources::{RedfishResourcesExt as _, attribute_map};

/// HPE iLO boot behavior.
///
/// iLO rejects `BootSourceOverride` writes. A UEFI HTTP URI is pinned through
/// BIOS attributes; any other override moves the target's category to the
/// front of the persistent boot order.
pub(crate) struct IloBootOrder;

const URL_BOOT_FILE: &str = "UrlBootFile";
const PRE_BOOT_NETWORK: &str = "PreBootNetwork";

#[async_trait]
impl<B: Bmc> BootOrder<B> for IloBootOrder {
    fn standard(&self) -> &dyn BootOrder<B> {
        &StandardBootOrder
    }

    fn supports_ipv6_http_boot(&self) -> bool {
        true
    }

    fn reserved_bios_attributes(&self) -> FixedBiosSettings {
        FixedBiosSettings::new([URL_BOOT_FILE, PRE_BOOT_NETWORK].map(BiosAttributePattern::Exact))
    }

    async fn set_override(
        &self,
        cx: &OpCx<'_, B>,
        override_setting: &BootUpdate,
    ) -> Result<DriverOutcome, PlatformError> {
        if let Some(uri) = override_setting.http_boot_uri.as_deref() {
            return cx
                .stage_bios_attributes(&attribute_map([
                    (URL_BOOT_FILE, json!(uri)),
                    (PRE_BOOT_NETWORK, json!("IPv4")),
                ]))
                .await;
        }
        let category = match override_setting.boot_source_override_target {
            Some(BootSource::Pxe | BootSource::UefiHttp) => "nic.",
            Some(BootSource::Hdd) => "hd.",
            _ => return Err(PlatformError::Unsupported),
        };
        set_persistent_boot_first(cx, category).await
    }

    async fn status(
        &self,
        cx: &OpCx<'_, B>,
        selector: &BootInterfaceSelector,
    ) -> Result<BootOrderStatus, PlatformError> {
        self.status_for_family(cx, selector, IpAddressFamily::Ipv4)
            .await
    }

    async fn status_for_family(
        &self,
        cx: &OpCx<'_, B>,
        selector: &BootInterfaceSelector,
        family: IpAddressFamily,
    ) -> Result<BootOrderStatus, PlatformError> {
        let inventory = http_inventory(cx, selector, family).await?;
        Ok(BootOrderStatus {
            boot_interface_first: inventory
                .order
                .entries
                .as_ref()
                .and_then(|order| order.first())
                .is_some_and(|first| inventory.eligible.contains(first)),
            disk_enabled: None,
            other_network_options_disabled: None,
        })
    }

    /// The boot order of the individual System resource, as [`Self::status`]
    /// reads it.
    async fn current(&self, cx: &OpCx<'_, B>) -> Result<CurrentBootOrder, PlatformError> {
        let order = HpeBootOrder::read(cx.service_root(), &cx.system().await?.raw().odata_id)
            .await
            .map_err(|error| cx.map_redfish_error(error))?;
        Ok(CurrentBootOrder {
            entries: resolved_boot_order(cx, &order.entries.unwrap_or_default(), |error| {
                matches!(error, PlatformError::Unsupported)
            })
            .await?,
            oem: Vec::new(),
        })
    }

    /// Swaps the HTTP option into the first slot of the live boot order. iLO
    /// refuses boot-order changes while the host is in POST; that refusal is
    /// not an error, and the next status read shows whether the order holds.
    async fn configure(
        &self,
        cx: &OpCx<'_, B>,
        selector: &BootInterfaceSelector,
    ) -> Result<DriverOutcome, PlatformError> {
        self.configure_for_family(cx, selector, IpAddressFamily::Ipv4)
            .await
    }

    /// A full IPv6 order replacement is conditional on the same System
    /// revision used for discovery. Leave a stale or refused write for the
    /// controller to read back before it decides whether to try again.
    async fn configure_for_family(
        &self,
        cx: &OpCx<'_, B>,
        selector: &BootInterfaceSelector,
        family: IpAddressFamily,
    ) -> Result<DriverOutcome, PlatformError> {
        let HttpInventory {
            eligible,
            order: HpeBootOrder { entries, etag },
            system,
        } = http_inventory(cx, selector, family)
            .await
            .map_err(|error| {
                if family == IpAddressFamily::Ipv6 {
                    PlatformError::NotSent {
                        source: Box::new(error),
                    }
                } else {
                    error
                }
            })?;
        let mut order = entries.unwrap_or_default();
        // Collection order is not boot priority. Ignore unlisted duplicates
        // and promote the earliest eligible persistent reference.
        let position = order
            .iter()
            .position(|entry| eligible.contains(entry))
            .ok_or_else(|| PlatformError::MissingBootOption {
                description: match family {
                    IpAddressFamily::Ipv4 => {
                        format!("HTTP IPv4 BootOrder entry among {}", eligible.join(", "))
                    }
                    IpAddressFamily::Ipv6 => {
                        "no listed IPv6 HTTP boot option for the selected NIC".into()
                    }
                },
            })?;
        if family == IpAddressFamily::Ipv6 {
            if position == 0 {
                return Ok(DriverOutcome::complete());
            }
            // A missing or wildcard revision would authorize replacing an
            // order we did not observe. A list would accept other revisions.
            if !etag
                .as_ref()
                .is_some_and(|tag| is_single_entity_tag(&tag.to_string()))
            {
                return Err(PlatformError::NotSent {
                    source: Box::new(PlatformError::NotReady {
                        message: "iLO did not report a single revision for its boot order".into(),
                    }),
                });
            }
        }
        order.swap(0, position);
        let update = ComputerSystemUpdate::builder()
            .with_boot(BootUpdate::builder().with_boot_order(order).build())
            .build();
        match cx
            .service_root()
            .compat()
            // iLO can send an error body with HTTP 200. A typed response lets
            // the transport distinguish that reply from an updated System.
            .update::<_, NavProperty<ComputerSystemSchema>>(&system, etag.as_ref(), &update)
            .await
            .map(DriverOutcome::from)
            .map_err(|error| cx.map_redfish_error(error.into()))
        {
            // A stale If-Match is distinct from a POST refusal, even when
            // firmware also reports the POST message ID.
            Err(PlatformError::Bmc {
                status, message_id, ..
            }) if family == IpAddressFamily::Ipv6
                && status != 412
                && message_id.as_deref().and_then(|id| id.rsplit('.').next())
                    == Some(UNABLE_TO_MODIFY_DURING_POST) =>
            {
                Err(PlatformError::NotReady {
                    message: "iLO refused the IPv6 boot-order write during POST".into(),
                })
            }
            Err(PlatformError::Bmc {
                message_id,
                message,
                ..
            }) if family == IpAddressFamily::Ipv4
                && (message_id
                    .as_deref()
                    .is_some_and(|id| id.ends_with(UNABLE_TO_MODIFY_DURING_POST))
                    || message.contains(UNABLE_TO_MODIFY_DURING_POST)) =>
            {
                Ok(DriverOutcome::complete())
            }
            result => result,
        }
    }
}

const UNABLE_TO_MODIFY_DURING_POST: &str = "UnableToModifyDuringSystemPOST";

/// Strong and weak entity tags both name a single revision on iLO. RFC 9110
/// permits an empty opaque tag, but not embedded quotes, controls, or spaces.
fn is_single_entity_tag(value: &str) -> bool {
    value
        .strip_prefix("W/")
        .unwrap_or(value)
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .is_some_and(|opaque| {
            opaque
                .bytes()
                .all(|b| b == 0x21 || (0x23..=0x7e).contains(&b) || b >= 0x80)
        })
}

struct HttpInventory {
    eligible: Vec<String>,
    order: HpeBootOrder,
    system: ODataId,
}

/// Read eligible HTTP references and the individual System's persistent order.
/// Several inventory entries can describe the same NIC; keep them until the
/// caller can select the one firmware actually lists in BootOrder.
async fn http_inventory<B: Bmc>(
    cx: &OpCx<'_, B>,
    selector: &BootInterfaceSelector,
    family: IpAddressFamily,
) -> Result<HttpInventory, PlatformError> {
    let raw_mac = cx.boot_interface_mac(selector).await?;
    let mac = raw_mac.parse::<MacAddress>().map_err(|_| match family {
        IpAddressFamily::Ipv4 => PlatformError::MissingBootOption {
            description: format!("HTTP IPv4 {}", raw_mac.to_uppercase()),
        },
        IpAddressFamily::Ipv6 => PlatformError::InvalidResponse {
            message: "the selected interface reports an invalid MAC address".into(),
        },
    })?;
    let system = cx.system().await?.raw().odata_id.clone();
    let read_order = async || {
        HpeBootOrder::read(cx.service_root(), &system)
            .await
            .map_err(|error| cx.map_redfish_error(error))
    };
    let before = match family {
        IpAddressFamily::Ipv4 => None,
        IpAddressFamily::Ipv6 => Some(read_order().await?),
    };
    let eligible: Vec<_> = cx
        .boot_options()
        .await?
        .iter()
        .filter(|option| hpe_http_boot_option_matches_for_family(option, mac, family))
        .filter_map(|option| option.raw().boot_option_reference.clone())
        .collect();
    // Keep the IPv4 missing-option diagnostic. For IPv6, a complete, stable
    // inventory without the requested option is a negative readiness result;
    // only the setter reports MissingBootOption to the discovery retry loop.
    if eligible.is_empty() && family == IpAddressFamily::Ipv4 {
        return Err(PlatformError::MissingBootOption {
            description: format!("HTTP IPv4 {mac}"),
        });
    }
    let order = read_order().await?;
    // Recheck the System after reading the option members. Its ETag cannot
    // cover changes a BMC makes to a member without revising the System.
    if before.is_some_and(|before| before != order) {
        return Err(PlatformError::NotReady {
            message: "iLO boot order changed during IPv6 HTTP boot option discovery".into(),
        });
    }
    Ok(HttpInventory {
        eligible,
        order,
        system,
    })
}

/// Moves every persistent boot entry naming `category` to the front.
async fn set_persistent_boot_first<B: Bmc>(
    cx: &OpCx<'_, B>,
    category: &str,
) -> Result<DriverOutcome, PlatformError> {
    let boot = cx
        .bios()
        .await?
        .oem_hpe()
        .map_err(|error| cx.map_redfish_error(error))?
        .ok_or(PlatformError::Unsupported)?
        .boot_settings()
        .await
        .map_err(|error| cx.map_redfish_error(error))?
        .ok_or(PlatformError::Unsupported)?;
    let order =
        boot.persistent_boot_config_order()
            .ok_or_else(|| PlatformError::InvalidResponse {
                message: "HPE boot settings report no PersistentBootConfigOrder".to_string(),
            })?;
    let order = category_first(order, category);
    boot.settings()
        .await
        .map_err(|error| cx.map_redfish_error(error))?
        .ok_or(PlatformError::Unsupported)?
        .update(
            &HpeServerBootSettingsUpdate::builder()
                .with_persistent_boot_config_order(order)
                .build(),
        )
        .await
        .map(DriverOutcome::from)
        .map_err(|error| cx.map_redfish_error(error))
}

/// Each entry naming `category` is inserted at the front as it is met, so
/// matching entries end up first in reverse order.
fn category_first(order: &[String], category: &str) -> Vec<String> {
    let mut reordered = Vec::with_capacity(order.len());
    for entry in order {
        if entry.to_ascii_lowercase().contains(category) {
            reordered.insert(0, entry.clone());
        } else {
            reordered.push(entry.clone());
        }
    }
    reordered
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::http::{Method, StatusCode};
    use axum::routing::get;
    use bmc_mock::test_support::axum_http_client::AxumRouterHttpClient;
    use bmc_mock::test_support::{record_writes, serve_https};
    use nv_redfish::ServiceRoot;
    use nv_redfish::bmc_http::reqwest::{Client, ClientParams};
    use nv_redfish::bmc_http::{BmcCredentials, CacheSettings, HttpBmc};
    use serde_json::json;

    use super::*;
    use crate::test_support::{Fixture, body, path};

    const SYSTEM: &str = "/redfish/v1/Systems/1";

    /// Supply duplicate HTTP options and a stale expanded System so tests
    /// cannot accidentally use collection order as persistent priority.
    fn http_fixture(order: &[&str], etag: Option<&str>) -> Fixture {
        const BOOT_OPTIONS: &str = "/redfish/v1/Systems/1/BootOptions";
        let option = |id: &str, name: &str| {
            json!({"@odata.id": format!("{BOOT_OPTIONS}/{id}"), "Id": id, "Name": id,
                   "BootOptionReference": format!("Boot{id}"), "DisplayName": name})
        };
        // The stale expanded snapshot disagrees with both positive and negative status cases.
        let expanded_order = if order.first() == Some(&"Boot0002") {
            ["Boot0001", "Boot0004", "Boot0002"]
        } else {
            ["Boot0004", "Boot0002", "Boot0001"]
        };
        Fixture::new("HPE", "", "1", "1")
            .document(
                SYSTEM,
                json!({"@odata.id": SYSTEM, "@odata.etag": etag, "Id": "1",
                       "Name": "Computer System",
                       "Boot": {"BootOrder": order,
                                "BootOptions": {"@odata.id": BOOT_OPTIONS}}}),
            )
            // The expanded member is stale in both priority and revision.
            .document(
                "/redfish/v1/Systems",
                json!({"@odata.id": "/redfish/v1/Systems", "Name": "Systems",
                    "@odata.type": "#ComputerSystemCollection.ComputerSystemCollection",
                    "Members": [{"@odata.id": SYSTEM, "Id": "1", "Name": "System",
                        "@odata.etag": "W/\"old\"",
                        "Boot": {"BootOrder": expanded_order,
                            "BootOptions": {"@odata.id": BOOT_OPTIONS}}}]}),
            )
            .document(
                BOOT_OPTIONS,
                json!({"@odata.id": BOOT_OPTIONS, "Name": "Boot Options",
                       "@odata.type": "#BootOptionCollection.BootOptionCollection",
                       "Members": [{"@odata.id": format!("{BOOT_OPTIONS}/0003")},
                                   {"@odata.id": format!("{BOOT_OPTIONS}/0004")},
                                   {"@odata.id": format!("{BOOT_OPTIONS}/0001")},
                                   {"@odata.id": format!("{BOOT_OPTIONS}/0002")},
                                   {"@odata.id": format!("{BOOT_OPTIONS}/0006")}]}),
            )
            // 0003 is unlisted; 0004 is listed below 0002. Neither may hide 0002.
            .document(
                &format!("{BOOT_OPTIONS}/0003"),
                option("0003", "HTTP IPv4 Network Adapter - B8:3F:D2:D7:F7:4A"),
            )
            .document(
                &format!("{BOOT_OPTIONS}/0004"),
                option("0004", "HTTP IPv4 Network Adapter - B8:3F:D2:D7:F7:4A"),
            )
            .document(
                &format!("{BOOT_OPTIONS}/0001"),
                option("0001", "Embedded RAID"),
            )
            .document(&format!("{BOOT_OPTIONS}/0002"), {
                // Empty and absent paths both permit the legacy name fallback.
                let mut entry = option("0002", "HTTP IPv4 Network Adapter - B8:3F:D2:D7:F7:4A");
                entry["UefiDevicePath"] = json!("");
                entry
            })
            .document(&format!("{BOOT_OPTIONS}/0006"), {
                let mut entry = option("0006", "OCP port 1");
                entry["UefiDevicePath"] = json!("MAC(B83FD2D7F74A)/IPv6(::)/Dns(::1)/Uri()");
                entry
            })
    }

    /// iLO uses the individual System's order and revision, including when a
    /// listed duplicate is already first. Firmware without an ETag remains
    /// writable; neither path may select an unlisted collection duplicate.
    #[tokio::test]
    async fn persistent_priority_and_revision_control_http_boot() {
        for (order, etag, ready, expected_order) in [
            // Swap the earliest listed match, not the first collection match.
            (
                ["Boot0001", "Boot0002", "Boot0004"],
                Some("W/\"B01D9781\""),
                false,
                ["Boot0002", "Boot0001", "Boot0004"],
            ),
            // An unlisted duplicate must not hide a ready entry; no ETag is legal.
            (
                ["Boot0002", "Boot0001", "Boot0004"],
                None,
                true,
                ["Boot0002", "Boot0001", "Boot0004"],
            ),
        ] {
            let bmc = http_fixture(&order, etag).build().await;
            let cx = bmc.cx().await;
            let selector = BootInterfaceSelector::Mac("B8:3F:D2:D7:F7:4A".parse().expect("MAC"));
            assert_eq!(
                IloBootOrder
                    .status(&cx, &selector)
                    .await
                    .expect("boot status")
                    .boot_interface_first,
                ready,
                "{order:?}"
            );
            IloBootOrder
                .configure(&cx, &selector)
                .await
                .expect("configure succeeds");
            let writes = bmc.writes();
            assert_eq!(writes.len(), 1);
            assert_eq!(path(&writes[0]), SYSTEM);
            assert_eq!(
                body(&writes[0]),
                json!({"Boot": {"BootOrder": expected_order}})
            );
            // The compatibility client uses a wildcard when both revision reads lack a tag.
            assert_eq!(writes[0].headers["if-match"], etag.unwrap_or("*"));
        }
    }

    /// A matching inventory entry is not permission to insert a new reference
    /// into iLO's persistent order. Diagnose the missing listed entry without writing.
    #[tokio::test]
    async fn unlisted_http_options_do_not_write_the_boot_order() {
        let bmc = http_fixture(&["Boot0001"], None).build().await;
        let cx = bmc.cx().await;
        let selector = BootInterfaceSelector::Mac("B8:3F:D2:D7:F7:4A".parse().expect("MAC"));
        let result = IloBootOrder.configure(&cx, &selector).await;
        assert!(
            matches!(result, Err(PlatformError::MissingBootOption { ref description })
            if description == "HTTP IPv4 BootOrder entry among Boot0003, Boot0004, Boot0002"),
            "{result:?}"
        );
        assert!(bmc.writes().is_empty());
    }

    /// A complete inventory without the selected NIC starts boot-option
    /// discovery. A failed member read cannot establish that the NIC is absent.
    #[tokio::test]
    async fn ipv6_status_distinguishes_an_absent_option_from_a_failed_read() {
        let nic = BootInterfaceSelector::Mac("02:00:00:00:00:17".parse().expect("MAC"));
        for member_unavailable in [false, true] {
            let mut fixture = http_fixture(&["Boot0001", "Boot0006"], None);
            if member_unavailable {
                fixture = fixture.respond(
                    Method::GET,
                    &format!("{SYSTEM}/BootOptions/0006"),
                    StatusCode::SERVICE_UNAVAILABLE,
                    None,
                );
            }
            let bmc = fixture.build().await;
            let cx = bmc.cx().await;
            let status = IloBootOrder
                .status_for_family(&cx, &nic, IpAddressFamily::Ipv6)
                .await;
            let setup = IloBootOrder
                .configure_for_family(&cx, &nic, IpAddressFamily::Ipv6)
                .await;
            if member_unavailable {
                assert!(matches!(
                    status,
                    Err(PlatformError::Bmc { status: 503, .. })
                ));
                assert!(matches!(setup, Err(PlatformError::NotSent { source })
                    if matches!(*source, PlatformError::Bmc { status: 503, .. })));
            } else {
                assert!(!status.expect("complete inventory").boot_interface_first);
                assert!(matches!(
                    setup,
                    Err(PlatformError::MissingBootOption { .. })
                ));
            }
            assert!(bmc.writes().is_empty());
        }
    }

    /// Only a changed order with a single observed revision may reach PATCH.
    /// An already-first option needs no revision because it makes no write.
    #[tokio::test]
    async fn ipv6_boot_order_replacement_requires_its_observed_revision() {
        let disk_first = ["Boot0001", "Boot0002", "Boot0006"];
        let ipv6_first = ["Boot0006", "Boot0002", "Boot0001"];
        for (order, revision, ready) in [
            (disk_first, Some("W/\"actual\""), false),
            (ipv6_first, None, true),
            (disk_first, None, false),
            (disk_first, Some("*"), false),
            (disk_first, Some("\"old\", \"other\""), false),
        ] {
            let bmc = http_fixture(&order, revision).build().await;
            let cx = bmc.cx().await;
            let nic = BootInterfaceSelector::Mac("B8:3F:D2:D7:F7:4A".parse().expect("MAC"));
            let family = IpAddressFamily::Ipv6;
            assert_eq!(
                IloBootOrder
                    .status_for_family(&cx, &nic, family)
                    .await
                    .expect("status")
                    .boot_interface_first,
                ready
            );
            let result = IloBootOrder.configure_for_family(&cx, &nic, family).await;
            let writes = bmc.writes();
            if ready {
                assert!(result.is_ok());
                assert!(writes.is_empty());
            } else if revision == Some("W/\"actual\"") {
                assert!(result.is_ok());
                assert_eq!(writes.len(), 1);
                assert_eq!(path(&writes[0]), SYSTEM);
                assert_eq!(writes[0].headers["if-match"], "W/\"actual\"");
                assert_eq!(body(&writes[0]), json!({"Boot":{"BootOrder":ipv6_first}}));
            } else {
                assert!(matches!(result, Err(PlatformError::NotSent { source })
                    if matches!(*source, PlatformError::NotReady { .. })));
                assert!(writes.is_empty());
            }
        }
    }

    /// A concurrent System update invalidates discovery even if the new
    /// revision still reports the same BootOrder. No conditional write is safe.
    #[tokio::test]
    async fn ipv6_system_revision_churn_is_reported_before_any_write() {
        let (router, identity) = http_fixture(&["Boot0001", "Boot0006"], None).into_router();
        let reads = Arc::new(AtomicUsize::new(0));
        let router = router.route(
            SYSTEM,
            get(move || {
                let revision = reads.fetch_add(1, Ordering::Relaxed);
                async move {
                    axum::Json(json!({
                        "@odata.id": SYSTEM, "@odata.etag": format!("W/\"{revision}\""),
                        "Id": "1", "Name": "Computer System",
                        "Boot": {"BootOrder": ["Boot0001", "Boot0006"],
                                 "BootOptions": {"@odata.id": format!("{SYSTEM}/BootOptions")}},
                    }))
                }
            }),
        );
        let client = AxumRouterHttpClient::new(router);
        let bmc = Arc::new(HttpBmc::new(
            client.clone(),
            "https://bmc.test".parse().expect("fixture URL"),
            BmcCredentials::new("root".into(), "password".into()),
            CacheSettings::with_capacity(0),
        ));
        let root = ServiceRoot::new(bmc.clone()).await.expect("service root");
        let cx = OpCx::new(bmc.as_ref(), &root, &identity);
        let nic = BootInterfaceSelector::Mac("B8:3F:D2:D7:F7:4A".parse().expect("MAC"));
        let result = IloBootOrder
            .configure_for_family(&cx, &nic, IpAddressFamily::Ipv6)
            .await;
        assert!(matches!(result, Err(PlatformError::NotSent { source })
            if matches!(*source, PlatformError::NotReady { .. })));
        assert!(
            client
                .take_requests()
                .iter()
                .all(|request| request.method == Method::GET)
        );
    }

    /// iLO's HTTP 200 replies can still reject a write. Exercise the production
    /// decoder: only IPv4 accepts a POST refusal, and IPv6 preserves a stale
    /// conditional write even when its error body also mentions POST.
    #[tokio::test]
    async fn http_write_replies_preserve_ilo_error_semantics() {
        use IpAddressFamily::{Ipv4, Ipv6};

        enum Reply {
            Complete,
            NotReady,
            BmcError,
        }
        for (family, status, message_id, expected) in [
            // A rejected write is not a successfully decoded arbitrary JSON entity.
            (
                Ipv4,
                StatusCode::OK,
                "iLO.2.0.InvalidOperationForSystemState",
                Reply::BmcError,
            ),
            // Firmware's explicit success message is accepted by the compatibility layer.
            (Ipv4, StatusCode::OK, "Base.1.0.Success", Reply::Complete),
            // IPv4 tolerates this POST refusal; later status checks verify the order.
            (
                Ipv4,
                StatusCode::BAD_REQUEST,
                "iLO.2.0.UnableToModifyDuringSystemPOST",
                Reply::Complete,
            ),
            // The POST exception must not suppress an unrelated rejected write.
            (
                Ipv4,
                StatusCode::PRECONDITION_FAILED,
                "Base.1.0.PreconditionFailed",
                Reply::BmcError,
            ),
            (
                Ipv6,
                StatusCode::OK,
                "iLO.2.0.UnableToModifyDuringSystemPOST",
                Reply::NotReady,
            ),
            (
                Ipv6,
                StatusCode::PRECONDITION_FAILED,
                "iLO.2.0.UnableToModifyDuringSystemPOST",
                Reply::BmcError,
            ),
            // The error prose mentions POST, but its actual ID is not a refusal.
            (
                Ipv6,
                StatusCode::BAD_REQUEST,
                "iLO.2.0.NotUnableToModifyDuringSystemPOST",
                Reply::BmcError,
            ),
        ] {
            let message = match family {
                Ipv4 => "See ExtendedInfo",
                Ipv6 => "POST diagnostics: UnableToModifyDuringSystemPOST",
            };
            let (router, identity) = http_fixture(
                &["Boot0001", "Boot0002", "Boot0006"],
                Some("W/\"revision\""),
            )
            .respond(
                Method::PATCH,
                SYSTEM,
                status,
                Some(json!({
                    "error": {"code": "iLO.0.10.ExtendedInfo", "message": message,
                        "@Message.ExtendedInfo": [{"MessageId": message_id}]}
                })),
            )
            .into_router();
            let (router, writes) = record_writes(router);
            let (mut server, url) = serve_https("ilo-boot-write-reply", router);
            let client = Client::with_params(
                ClientParams::new()
                    .accept_invalid_certs(true)
                    .timeout(Duration::from_secs(5)),
            )
            .expect("test HTTP client");
            let bmc = Arc::new(HttpBmc::new(
                client,
                url,
                BmcCredentials::new("root".into(), "password".into()),
                CacheSettings::with_capacity(0),
            ));
            let root = ServiceRoot::new(bmc.clone()).await.expect("service root");
            let cx = OpCx::new(bmc.as_ref(), &root, &identity);
            let selector = BootInterfaceSelector::Mac("B8:3F:D2:D7:F7:4A".parse().expect("MAC"));
            let result = IloBootOrder
                .configure_for_family(&cx, &selector, family)
                .await;
            server.stop().await.expect("join mock server");
            assert_eq!(
                writes.lock().expect("recorded writes").len(),
                1,
                "{message_id}"
            );
            match expected {
                Reply::Complete => assert!(
                    matches!(result, Ok(DriverOutcome::Complete)),
                    "{message_id}: {result:?}"
                ),
                Reply::NotReady => assert!(
                    matches!(result, Err(PlatformError::NotReady { .. })),
                    "{message_id}: {result:?}"
                ),
                Reply::BmcError => assert!(
                    matches!(result, Err(PlatformError::Bmc { status: code, message_id: Some(ref actual), .. })
                    if code == status.as_u16() && actual == message_id),
                    "{message_id}: {result:?}"
                ),
            }
        }
    }

    /// Disabled options are skipped, a non-empty `UefiDevicePath` is
    /// authoritative even when the display name omits the MAC (as on OCP
    /// ports), and a misleading display name cannot override a PXE or mixed
    /// device path.
    #[tokio::test]
    async fn http_option_skips_disabled_and_trusts_uefi_device_path() {
        const BOOT_OPTIONS: &str = "/redfish/v1/Systems/1/BootOptions";
        let mac = "B8:3F:D2:D7:F7:4A";
        let path_ok =
            "PciRoot(0x1)/Pci(0x1,0x0)/MAC(b83fd2d7f74a)/IPv4(0.0.0.0)/Dns(192.0.2.53)/Uri()";
        let path_pxe = "PciRoot(0x1)/MAC(B83FD2D7F74A,0x1)/IPv4(0.0.0.0)";
        let path_mixed = format!("{path_ok},MAC(020000000002)/IPv4(0.0.0.0)");
        let bmc = Fixture::new("HPE", "", "1", "1")
            .document(
                SYSTEM,
                json!({
                    "@odata.id": SYSTEM, "Id": "1", "Name": "Computer System",
                    "Boot": {
                        "BootOrder": ["Boot0001", "Boot0002", "Boot0003", "Boot0004"],
                        "BootOptions": {"@odata.id": BOOT_OPTIONS},
                    },
                }),
            )
            .document(
                BOOT_OPTIONS,
                json!({
                    "@odata.id": BOOT_OPTIONS, "Name": "Boot Options",
                    "@odata.type": "#BootOptionCollection.BootOptionCollection",
                    "Members": [
                        {"@odata.id": format!("{BOOT_OPTIONS}/0005")},
                        {"@odata.id": format!("{BOOT_OPTIONS}/0001")},
                        {"@odata.id": format!("{BOOT_OPTIONS}/0002")},
                        {"@odata.id": format!("{BOOT_OPTIONS}/0003")},
                        {"@odata.id": format!("{BOOT_OPTIONS}/0004")},
                    ],
                }),
            )
            // A matching resource Id is not a declared firmware reference.
            .document(
                &format!("{BOOT_OPTIONS}/0005"),
                json!({
                    "@odata.id": format!("{BOOT_OPTIONS}/0005"), "Id": "Boot0001", "Name": "0005",
                    "BootOptionReference": null, "BootOptionEnabled": true,
                    "DisplayName": format!("HTTP IPv4 - {mac}"), "UefiDevicePath": path_ok
                }),
            )
            // Disabled option with matching path must be skipped.
            .document(
                &format!("{BOOT_OPTIONS}/0001"),
                json!({
                    "@odata.id": format!("{BOOT_OPTIONS}/0001"), "Id": "0001", "Name": "0001",
                    "BootOptionReference": "Boot0001",
                    "BootOptionEnabled": false,
                    "DisplayName": format!("HTTP IPv4 - {mac}"),
                    "UefiDevicePath": path_ok,
                }),
            )
            // Misleading HTTP display name with PXE device path must not match.
            .document(
                &format!("{BOOT_OPTIONS}/0002"),
                json!({
                    "@odata.id": format!("{BOOT_OPTIONS}/0002"), "Id": "0002", "Name": "0002",
                    "BootOptionReference": "Boot0002",
                    "BootOptionEnabled": true,
                    "DisplayName": format!("HTTP IPv4 - {mac}"),
                    "UefiDevicePath": path_pxe,
                }),
            )
            // Mixed HTTP + PXE composite device path must not match.
            .document(
                &format!("{BOOT_OPTIONS}/0003"),
                json!({
                    "@odata.id": format!("{BOOT_OPTIONS}/0003"), "Id": "0003", "Name": "0003",
                    "BootOptionReference": "Boot0003",
                    "BootOptionEnabled": true,
                    "DisplayName": format!("HTTP IPv4 - {mac}"),
                    "UefiDevicePath": path_mixed,
                }),
            )
            // OCP option whose display name omits MAC matches via UefiDevicePath.
            .document(
                &format!("{BOOT_OPTIONS}/0004"),
                json!({
                    "@odata.id": format!("{BOOT_OPTIONS}/0004"), "Id": "0004", "Name": "0004",
                    "BootOptionReference": "Boot0004",
                    "DisplayName": "OCP 3.0 Port 1",
                    "UefiDevicePath": path_ok,
                }),
            )
            .build()
            .await;
        let cx = bmc.cx().await;
        let selector = BootInterfaceSelector::Mac(mac.parse().expect("MAC"));

        assert_eq!(
            http_inventory(&cx, &selector, IpAddressFamily::Ipv4)
                .await
                .expect("HTTP option found")
                .eligible,
            ["Boot0004"]
        );
    }

    #[test]
    fn category_entries_move_to_the_front_in_reverse_order() {
        let order = [
            "HD.EmbRAID.1-1",
            "NIC.Slot.1-1",
            "Generic.USB.1-1",
            "NIC.Slot.2-1",
        ]
        .map(str::to_string);
        assert_eq!(
            category_first(&order, "nic."),
            [
                "NIC.Slot.2-1",
                "NIC.Slot.1-1",
                "HD.EmbRAID.1-1",
                "Generic.USB.1-1"
            ]
        );
    }
}
