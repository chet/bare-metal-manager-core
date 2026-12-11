// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Resolve the active VPC assignment's routing policy for admission and DPU configuration.
//! Routing transitions retain inactive assignments, so lookup matches the active VNI.

use std::collections::{HashMap, HashSet};

use carbide_network::virtualization::{
    GeneratedRouteTargets, RouteTargetContributions, RouteTargets, VpcVirtualizationType,
};
use carbide_uuid::vpc::VpcId;
use db::ObjectColumnFilter;
use model::resource_pool::OwnerType;
use model::resource_pool::allocation::{AllocationSource, ResourcePoolValue};
use model::resource_pool::common::{EXTERNAL_VPC_VNI, VPC_VNI};
use model::resource_pool::remote::{
    AllocationResult, ProviderRouteTargetMode, ProviderRouteTargetPolicy,
};
use model::vpc::{
    ALL_VPC_VIRTUALIZATION_TYPES, RouteTargetConfig, Vpc, VpcConfig,
    VpcVirtualizationTypeCapabilities,
};
use rpc::common::RouteTarget;
use rpc::forge::VpcRouteTargets;
use sqlx::PgConnection;

use crate::api::Api;
use crate::cfg::file::{FnnConfig, FnnRoutingProfileConfig, VpcPeeringPolicy};
use crate::handlers::vni::VNI_SLOT;
use crate::{CarbideError, CarbideResult};

/// Own membership before peer imports and the identities offered to a peer.
struct ResolvedPolicy {
    targets: RouteTargets<RouteTarget>,
    peer_identity: Vec<RouteTarget>,
    conditional_exports: Vec<RouteTarget>,
}

/// Reports policy on the serving assignment, ignoring retained inactive VNIs.
pub(crate) async fn has_policy(txn: &mut PgConnection, vpc: &Vpc) -> CarbideResult<bool> {
    Ok(load_active_policies(txn, std::slice::from_ref(vpc))
        .await?
        .contains_key(&vpc.id))
}

/// Checks only the VPC and active advertised peers used by its DPU configuration.
pub(crate) async fn requires_capability(
    api: &Api,
    txn: &mut PgConnection,
    vpc: &Vpc,
) -> CarbideResult<bool> {
    if vpc.config.network_virtualization_type != VpcVirtualizationType::Fnn {
        return Ok(false);
    }
    let mut vpcs = vec![vpc.clone()];
    if peering_enabled(api) {
        let ids =
            db::vpc_peering::get_active_vpc_peer_vnis(&mut *txn, vpc.id, advertised_peer_types())
                .await?
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>();
        vpcs.extend(
            db::vpc::find_by(&mut *txn, ObjectColumnFilter::List(db::vpc::IdColumn, &ids)).await?,
        );
    }
    Ok(!load_active_policies(txn, &vpcs).await?.is_empty())
}

/// Resolves complete membership for the DPU. Absent policy keeps the exact legacy output.
/// Peer IDs must already reflect the caller's active peering and virtualization policy.
pub(crate) async fn resolve_for_vpc(
    txn: &mut PgConnection,
    fnn: Option<&FnnConfig>,
    datacenter_asn: u32,
    vpc: &Vpc,
    peer_ids: &[VpcId],
) -> CarbideResult<Option<VpcRouteTargets>> {
    resolve_for_vpc_with_profile(txn, fnn, datacenter_asn, vpc, peer_ids, None).await
}

/// Uses the actual inline Admin profile when that caller does not use a named VPC profile.
/// Hold the routing read lock while collecting the VPC and peer inputs.
pub(crate) async fn resolve_for_vpc_with_profile(
    txn: &mut PgConnection,
    fnn: Option<&FnnConfig>,
    datacenter_asn: u32,
    vpc: &Vpc,
    peer_ids: &[VpcId],
    profile: Option<&FnnRoutingProfileConfig>,
) -> CarbideResult<Option<VpcRouteTargets>> {
    let mut peers = db::vpc::find_by(
        &mut *txn,
        ObjectColumnFilter::List(db::vpc::IdColumn, peer_ids),
    )
    .await?;
    let mut vpcs = peers.clone();
    vpcs.push(vpc.clone());
    let policies = load_active_policies(txn, &vpcs).await?;
    if policies.is_empty() {
        return Ok(None);
    }
    let admin_vpcs = admin_vpc_ids(txn).await?;
    let mut peer_imports = Vec::new();
    // Preserve the previous VNI ordering for generated peer identities.
    peers.sort_by_key(|peer| (peer.status.vni, peer.id));
    for peer in &peers {
        let resolved = resolve_vpc(
            peer,
            fnn,
            datacenter_asn,
            policies.get(&peer.id),
            &[],
            admin_profile(fnn, &admin_vpcs, peer.id),
        )?;
        if resolved.peer_identity.is_empty() {
            return Err(policy_error(format!(
                "VPC `{}` has no safe route-target identity for peering",
                peer.id
            )));
        }
        peer_imports.extend(resolved.peer_identity);
    }
    let resolved = resolve_vpc(
        vpc,
        fnn,
        datacenter_asn,
        policies.get(&vpc.id),
        &peer_imports,
        profile.or_else(|| admin_profile(fnn, &admin_vpcs, vpc.id)),
    )?;
    Ok(Some(VpcRouteTargets {
        imports: resolved.targets.imports,
        exports: resolved.targets.exports,
        import_automatically: resolved.targets.import_automatically,
    }))
}

/// Loads attached records once and selects each VPC's serving assignment.
async fn load_active_policies(
    txn: &mut PgConnection,
    vpcs: &[Vpc],
) -> CarbideResult<HashMap<VpcId, ProviderRouteTargetPolicy>> {
    let owners = vpcs
        .iter()
        .map(|vpc| (vpc.id.to_string(), vpc))
        .collect::<HashMap<_, _>>();
    let owner_ids = owners.keys().cloned().collect::<Vec<_>>();
    let records = db::resource_pool::remote::attached_for_owners_slot(
        &mut *txn,
        OwnerType::Vpc,
        &owner_ids,
        VNI_SLOT,
    )
    .await?;
    let mut active = HashSet::new();
    let mut policies = HashMap::new();
    for record in records {
        if record.pool_name != VPC_VNI && record.pool_name != EXTERNAL_VPC_VNI {
            return Err(policy_error(format!(
                "unexpected VPC VNI allocation pool `{}`",
                record.pool_name
            )));
        }
        let Some(vpc) = owners.get(&record.owner_id) else {
            return Err(policy_error(
                "VPC assignment lookup returned a different owner",
            ));
        };
        let AllocationSource::Remote {
            result: Some(AllocationResult::Allocated(assignment)),
            ..
        } = record.source
        else {
            return Err(policy_error(format!(
                "attached VPC allocation `{}` has no assignment",
                record.allocation_id
            )));
        };
        let ResourcePoolValue::Integer(value) = assignment.value else {
            return Err(policy_error(format!(
                "VPC `{}` has a noninteger VNI assignment",
                vpc.id
            )));
        };
        if vpc.status.vni.map(i64::from) != Some(value) {
            continue;
        }
        if !active.insert(vpc.id) {
            return Err(policy_error(format!(
                "VPC `{}` has multiple assignments for its active VNI",
                vpc.id
            )));
        }
        if let Some(policy) = assignment.route_target_policy {
            policies.insert(vpc.id, policy);
        }
    }
    Ok(policies)
}

/// Rechecks membership after a routing write under the existing exclusive routing lock.
/// Later profile exports cannot reuse a provider's reserved peer identity.
/// Changed VPCs advance affected host network versions so an earlier acknowledgement
/// cannot satisfy the new policy. An empty list audits retained state without writes.
pub(crate) async fn validate_routing(
    api: &Api,
    txn: &mut PgConnection,
    changed_vpcs: &[VpcId],
) -> CarbideResult<()> {
    let vpcs = db::vpc::find_by(&mut *txn, ObjectColumnFilter::<db::vpc::IdColumn>::All).await?;
    let policies = load_active_policies(txn, &vpcs).await?;
    if policies.is_empty() {
        return Ok(());
    }
    let admin_vpcs = admin_vpc_ids(txn).await?;
    let fnn = api.runtime_config.fnn.as_ref();
    let resolved = vpcs
        .iter()
        .map(|vpc| {
            resolve_vpc(
                vpc,
                fnn,
                api.runtime_config.datacenter_asn,
                policies.get(&vpc.id),
                &[],
                admin_profile(fnn, &admin_vpcs, vpc.id),
            )
            .map(|policy| (vpc.id, policy))
        })
        .collect::<CarbideResult<HashMap<_, _>>>()?;
    let duplicate_vpcs = db::tenant_prefix_overlap::find_duplicate_vpc_ids(
        &mut *txn,
        api.runtime_config.tenant_prefix_overlap_enabled,
    )
    .await?;
    validate_prefix_reuse(&duplicate_vpcs, &policies, &resolved)?;
    let mut dependent_vpcs = policies
        .keys()
        .copied()
        .filter(|id| changed_vpcs.is_empty() || changed_vpcs.contains(id))
        .collect::<HashSet<_>>();
    for (id, policy) in &policies {
        // Declared identities remain exclusive before the first peering.
        validate_peer_identity(*id, &resolve_targets(&policy.peer_identity)?, &resolved)?;
    }
    if peering_enabled(api) {
        let ids = db::vpc_peering::find_ids(&mut *txn, None).await?;
        for peering in db::vpc_peering::find_by_ids(&mut *txn, ids).await? {
            // Admission retains deleting permissions until withdrawal is acknowledged.
            for (receiver_id, source_id) in [
                (peering.vpc_id, peering.peer_vpc_id),
                (peering.peer_vpc_id, peering.vpc_id),
            ] {
                let Some(receiver) = vpcs.iter().find(|vpc| vpc.id == receiver_id) else {
                    continue;
                };
                let Some(source) = vpcs.iter().find(|vpc| vpc.id == source_id) else {
                    continue;
                };
                if !receiver
                    .config
                    .network_virtualization_type
                    .imports_peer_vnis_into_overlay()
                    || !source
                        .config
                        .network_virtualization_type
                        .vni_advertised_to_peers()
                {
                    continue;
                }
                let source_policy = &resolved[&source_id];
                if source_policy.peer_identity.is_empty() {
                    return Err(policy_error(format!(
                        "VPC `{source_id}` has no safe route-target identity for peering"
                    )));
                }
                validate_peer_identity(source_id, &source_policy.peer_identity, &resolved)?;
                if policies.contains_key(&source_id)
                    && (changed_vpcs.is_empty()
                        || changed_vpcs.contains(&source_id)
                        || changed_vpcs.contains(&receiver_id))
                {
                    dependent_vpcs.insert(receiver_id);
                }
            }
        }
    }
    crate::instance::validate_existing_vpc_route_target_capabilities(
        api,
        txn,
        &dependent_vpcs.into_iter().collect::<Vec<_>>(),
        !changed_vpcs.is_empty(),
    )
    .await
}

/// Finds Admin identity from its segment attachment rather than its name or VNI.
async fn admin_vpc_ids(txn: &mut PgConnection) -> CarbideResult<HashSet<VpcId>> {
    match db::network_segment::admin(txn).await {
        Ok(segments) => Ok(segments
            .into_iter()
            .filter_map(|segment| segment.config.vpc_id)
            .collect()),
        Err(error) if error.is_not_found() => Ok(HashSet::new()),
        Err(error) => Err(error.into()),
    }
}

/// Selects the inline profile only for VPCs attached to the Admin network.
fn admin_profile<'a>(
    fnn: Option<&'a FnnConfig>,
    admin_vpcs: &HashSet<VpcId>,
    id: VpcId,
) -> Option<&'a FnnRoutingProfileConfig> {
    if !admin_vpcs.contains(&id) {
        return None;
    }
    fnn.and_then(|fnn| fnn.admin_vpc.as_ref())
        .map(|admin| &admin.routing_profile)
}

/// Resolves membership against the active VNI, rejecting unusable retained state.
fn resolve_vpc(
    vpc: &Vpc,
    fnn: Option<&FnnConfig>,
    datacenter_asn: u32,
    policy: Option<&ProviderRouteTargetPolicy>,
    peers: &[RouteTarget],
    profile: Option<&FnnRoutingProfileConfig>,
) -> CarbideResult<ResolvedPolicy> {
    let vni = vpc
        .status
        .vni
        .and_then(|value| u32::try_from(value).ok())
        .ok_or_else(|| policy_error(format!("VPC `{}` has no usable active VNI", vpc.id)))?;
    resolve_own(
        &vpc.config,
        vni,
        fnn,
        datacenter_asn,
        policy,
        peers,
        profile,
    )
}

/// Composes configured and provider sources without importing arbitrary shared export tags.
fn resolve_own(
    config: &VpcConfig,
    vni: u32,
    fnn: Option<&FnnConfig>,
    datacenter_asn: u32,
    policy: Option<&ProviderRouteTargetPolicy>,
    peers: &[RouteTarget],
    profile: Option<&FnnRoutingProfileConfig>,
) -> CarbideResult<ResolvedPolicy> {
    let own = RouteTarget {
        asn: datacenter_asn,
        vni: Some(vni),
        vni_self: false,
    };
    if config.network_virtualization_type != VpcVirtualizationType::Fnn {
        if policy.is_some() {
            return Err(policy_error(
                "provider route-target policy requires an FNN VPC",
            ));
        }
        return Ok(ResolvedPolicy {
            targets: RouteTargets {
                imports: vec![own],
                exports: vec![own],
                import_automatically: true,
            },
            peer_identity: vec![own],
            conditional_exports: vec![],
        });
    }
    let fnn =
        fnn.ok_or_else(|| policy_error("provider route-target policy requires FNN configuration"))?;
    let profile = match profile {
        Some(profile) => profile.to_rpc(Some(vni)),
        None => fnn.resolve_vpc_routing_profile(config)?.to_rpc(Some(vni)),
    }
    .map_err(|error| policy_error(error.to_string()))?;
    let common_export = fnn
        .common_internal_route_target
        .as_ref()
        .map(resolve_target)
        .transpose()?;
    let site_imports = resolve_targets(&fnn.additional_route_target_imports)?;
    let contributions = RouteTargetContributions {
        profile_imports: &profile.route_target_imports,
        profile_exports: &profile.route_targets_on_exports,
        common_export: common_export.as_ref(),
        site_imports: &site_imports,
    };
    let generated = match policy.map(|policy| policy.mode) {
        Some(ProviderRouteTargetMode::Replace) => {
            if !fnn.allow_provider_route_target_replacement {
                return Err(policy_error(
                    "provider route-target replacement requires fnn.allow_provider_route_target_replacement",
                ));
            }
            GeneratedRouteTargets::Replace
        }
        Some(ProviderRouteTargetMode::Preserve) | None => GeneratedRouteTargets::Preserve,
    };
    let (provider_imports, provider_exports) = match policy {
        Some(policy) => {
            if generated == GeneratedRouteTargets::Replace
                && (policy.imports.is_none() || policy.exports.is_none())
            {
                return Err(policy_error(
                    "provider route-target replacement requires both import and export directions",
                ));
            }
            (
                resolve_targets(policy.imports.as_deref().unwrap_or_default())?,
                resolve_targets(policy.exports.as_deref().unwrap_or_default())?,
            )
        }
        None => (vec![], vec![]),
    };
    // Peer imports cannot supply the common target required between members of this VPC.
    let own_targets = contributions.compose_with_provider(
        own,
        &[],
        &provider_imports,
        &provider_exports,
        generated,
    );
    if policy.is_some()
        && !own_targets
            .imports
            .iter()
            .any(|target| own_targets.exports.contains(target))
    {
        return Err(policy_error(
            "effective VPC import and export route targets must share at least one target",
        ));
    }
    let declared_identity = policy
        .map(|policy| resolve_targets(&policy.peer_identity))
        .transpose()?
        .unwrap_or_default();
    if declared_identity
        .iter()
        .any(|identity| !own_targets.exports.contains(identity))
    {
        return Err(policy_error(
            "provider peer identity must be included in the VPC's effective exports",
        ));
    }
    let peer_identity =
        if declared_identity.is_empty() && generated == GeneratedRouteTargets::Preserve {
            vec![own]
        } else {
            declared_identity
        };
    Ok(ResolvedPolicy {
        targets: contributions.compose_with_provider(
            own,
            peers,
            &provider_imports,
            &provider_exports,
            generated,
        ),
        peer_identity,
        conditional_exports: profile
            .route_targets_on_exports_by_prefix
            .into_iter()
            .flat_map(|entry| entry.route_targets)
            .collect(),
    })
}

/// An identity must not import another VPC's unconditional or conditional exports.
fn validate_peer_identity(
    id: VpcId,
    identities: &[RouteTarget],
    policies: &HashMap<VpcId, ResolvedPolicy>,
) -> CarbideResult<()> {
    for identity in identities {
        if policies.iter().any(|(other_id, policy)| {
            *other_id != id
                && (policy.targets.exports.contains(identity)
                    || policy.conditional_exports.contains(identity))
        }) {
            return Err(policy_error(format!(
                "VPC `{id}` peer route target `{}:{}` is exported by another VPC",
                identity.asn,
                identity.vni.unwrap_or_default()
            )));
        }
    }
    Ok(())
}

/// Prefix reuse supports configured isolation and authorized peering. Provider
/// membership that shares those routes has no corresponding isolation proof,
/// so it remains ineligible even when only one overlapping source is imported.
/// Retained prefixes include draining rows until their routes are withdrawn.
fn validate_prefix_reuse(
    duplicate_vpcs: &[VpcId],
    policies: &HashMap<VpcId, ProviderRouteTargetPolicy>,
    resolved: &HashMap<VpcId, ResolvedPolicy>,
) -> CarbideResult<()> {
    if duplicate_vpcs.is_empty() {
        return Ok(());
    }
    for (provider_id, policy) in policies {
        if duplicate_vpcs.contains(provider_id) {
            return Err(policy_error(format!(
                "VPC `{provider_id}` provider route-target policy is not eligible for overlapping prefixes"
            )));
        }
        let imports = resolve_targets(policy.imports.as_deref().unwrap_or_default())?;
        let exports = resolve_targets(policy.exports.as_deref().unwrap_or_default())?;
        for duplicate_id in duplicate_vpcs {
            let Some(duplicate) = resolved.get(duplicate_id) else {
                continue;
            };
            // Conditional exports can carry a reused prefix, so an unmatched
            // prefix selector cannot establish isolation for the whole VPC.
            let imports_duplicate = imports.iter().any(|target| {
                duplicate.targets.exports.contains(target)
                    || duplicate.conditional_exports.contains(target)
            });
            let exports_to_duplicate = exports
                .iter()
                .any(|target| duplicate.targets.imports.contains(target));
            if imports_duplicate || exports_to_duplicate {
                return Err(policy_error(format!(
                    "VPC `{provider_id}` provider route-target sharing with overlapping VPC `{duplicate_id}` is not supported"
                )));
            }
        }
    }
    Ok(())
}

/// Reuses routing-profile encoding checks for provider and configured targets.
fn resolve_target(target: &RouteTargetConfig) -> CarbideResult<RouteTarget> {
    target
        .resolve(None)
        .map(Into::into)
        .map_err(|error| policy_error(error.to_string()))
}

/// Preserves source order and duplicates while validating each target.
fn resolve_targets(targets: &[RouteTargetConfig]) -> CarbideResult<Vec<RouteTarget>> {
    targets.iter().map(resolve_target).collect()
}

/// Retained peerings follow the same policy override as DPU configuration.
fn peering_enabled(api: &Api) -> bool {
    matches!(
        api.runtime_config
            .vpc_peering_policy_on_existing
            .or(api.runtime_config.vpc_peering_policy),
        Some(VpcPeeringPolicy::Exclusive | VpcPeeringPolicy::Mixed)
    )
}

/// Uses the same advertised VPC types as the existing peer-VNI renderer.
fn advertised_peer_types() -> Vec<VpcVirtualizationType> {
    ALL_VPC_VIRTUALIZATION_TYPES
        .iter()
        .copied()
        .filter(|kind| kind.vni_advertised_to_peers())
        .collect()
}

/// Policy cannot activate until the provider or routing configuration is corrected.
fn policy_error(message: impl Into<String>) -> CarbideError {
    CarbideError::FailedPrecondition(message.into())
}

#[cfg(test)]
mod tests {
    use carbide_test_support::{Case, Outcome, check_cases};

    use super::*;

    /// Uses concrete encodable labels to distinguish the routing sources.
    fn target(vni: u32) -> RouteTargetConfig {
        RouteTargetConfig {
            asn: 64512,
            vni: Some(vni),
            vni_self: false,
        }
    }

    /// Supplies a named profile independently of the provider assignment.
    fn configuration() -> (VpcConfig, FnnConfig) {
        let config = VpcConfig {
            tenant_organization_id: "tenant".into(),
            tenant_keyset_id: None,
            network_virtualization_type: VpcVirtualizationType::Fnn,
            network_security_group_id: None,
            default_nvlink_logical_partition_id: None,
            vni: None,
            routing_profile_type: Some("test".into()),
            routing_profile_overrides: None,
            power_resource_group: None,
            slaac_enabled: false,
        };
        let fnn = FnnConfig {
            allow_provider_route_target_replacement: true,
            admin_vpc: None,
            common_internal_route_target: Some(target(3)),
            additional_route_target_imports: vec![target(4)],
            routing_profiles: HashMap::from([(
                "test".into(),
                FnnRoutingProfileConfig {
                    route_target_imports: Some(vec![target(2)]),
                    route_targets_on_exports: Some(vec![target(2)]),
                    ..Default::default()
                },
            )]),
            use_vpc_vrf_loopback: false,
        };
        (config, fnn)
    }

    /// Replacement removes generated membership while retaining configured sources and peers.
    #[test]
    fn resolved_membership_preserves_sources_and_order() {
        check_cases(
            [
                // Absent assignment metadata uses the previous composition unchanged.
                Case {
                    scenario: "absent",
                    input: None,
                    expect: Outcome::Yields((vec![1, 5, 2, 4], vec![1, 3, 2], true, vec![1])),
                },
                // Omitted imports and explicit empty exports add nothing in preserve mode.
                Case {
                    scenario: "preserve omitted and empty",
                    input: Some(ProviderRouteTargetPolicy {
                        mode: ProviderRouteTargetMode::Preserve,
                        imports: None,
                        exports: Some(vec![]),
                        peer_identity: vec![],
                    }),
                    expect: Outcome::Yields((vec![1, 5, 2, 4], vec![1, 3, 2], true, vec![1])),
                },
                // Shared export 8 must not become peer identity when only 7 was declared.
                Case {
                    scenario: "preserve additions",
                    input: Some(ProviderRouteTargetPolicy {
                        mode: ProviderRouteTargetMode::Preserve,
                        imports: Some(vec![target(6)]),
                        exports: Some(vec![target(7), target(8)]),
                        peer_identity: vec![target(7)],
                    }),
                    expect: Outcome::Yields((
                        vec![1, 5, 2, 4, 6],
                        vec![1, 3, 2, 7, 8],
                        true,
                        vec![7],
                    )),
                },
                // Empty replacement remains connected through the profile's shared target 2.
                Case {
                    scenario: "empty replacement",
                    input: Some(ProviderRouteTargetPolicy {
                        mode: ProviderRouteTargetMode::Replace,
                        imports: Some(vec![]),
                        exports: Some(vec![]),
                        peer_identity: vec![],
                    }),
                    expect: Outcome::Yields((vec![5, 2, 4], vec![3, 2], false, vec![])),
                },
            ],
            |policy| {
                let (config, fnn) = configuration();
                let resolved = resolve_own(
                    &config,
                    1,
                    Some(&fnn),
                    64512,
                    policy.as_ref(),
                    &[target(5).into()],
                    None,
                )
                .map_err(|error| error.to_string())?;
                let values = |targets: Vec<RouteTarget>| {
                    targets
                        .into_iter()
                        .map(|target| target.vni.expect("resolved target"))
                        .collect::<Vec<_>>()
                };
                Ok::<_, String>((
                    values(resolved.targets.imports),
                    values(resolved.targets.exports),
                    resolved.targets.import_automatically,
                    values(resolved.peer_identity),
                ))
            },
        );
    }

    /// Invalid assignment policy must fail before attachment, independently of peer imports.
    #[test]
    fn policy_admission_rejects_unsupported_membership() {
        #[derive(Debug)]
        enum Failure {
            OptIn,
            Direction,
            OwnMembership,
            PeerSubset,
            Encoding,
            NonFnn,
        }
        check_cases(
            [
                // A provider cannot enable replacement without the operator's configuration.
                Case {
                    scenario: "operator opt-in",
                    input: Failure::OptIn,
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
                // Absence differs from the explicit empty replacement accepted above.
                Case {
                    scenario: "omitted replacement direction",
                    input: Failure::Direction,
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
                // Imported peers cannot establish connectivity among this VPC's own DPUs.
                Case {
                    scenario: "no own shared membership",
                    input: Failure::OwnMembership,
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
                // An identity that this VPC never exports cannot establish peering.
                Case {
                    scenario: "identity not exported",
                    input: Failure::PeerSubset,
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
                // The provider wire parser accepts fields whose combined RT encoding Core rejects.
                Case {
                    scenario: "unencodable target",
                    input: Failure::Encoding,
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
                // ETV and Flat do not consume the FNN policy payload.
                Case {
                    scenario: "non-FNN VPC",
                    input: Failure::NonFnn,
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
            ],
            |failure| {
                let (mut config, mut fnn) = configuration();
                let mut policy = ProviderRouteTargetPolicy {
                    mode: ProviderRouteTargetMode::Replace,
                    imports: Some(vec![target(7)]),
                    exports: Some(vec![target(7)]),
                    peer_identity: vec![target(7)],
                };
                match failure {
                    Failure::OptIn => fnn.allow_provider_route_target_replacement = false,
                    Failure::Direction => policy.imports = None,
                    Failure::OwnMembership => {
                        fnn.routing_profiles
                            .insert("test".into(), FnnRoutingProfileConfig::default());
                        policy.imports = Some(vec![target(6)]);
                    }
                    Failure::PeerSubset => policy.peer_identity = vec![target(8)],
                    Failure::Encoding => {
                        policy.imports = Some(vec![RouteTargetConfig {
                            asn: u32::MAX,
                            vni: Some(u32::MAX),
                            vni_self: false,
                        }])
                    }
                    Failure::NonFnn => {
                        config.network_virtualization_type = VpcVirtualizationType::Flat
                    }
                }
                resolve_own(
                    &config,
                    1,
                    Some(&fnn),
                    64512,
                    Some(&policy),
                    &[target(7).into()],
                    None,
                )
                .map(|_| ())
                .map_err(|error| tonic::Status::from(error).code())
            },
        );
    }

    /// Conditional exports can share membership too, so they cannot masquerade as exclusive identity.
    #[test]
    fn peer_identity_excludes_other_vpc_exports() {
        check_cases(
            [
                // Unrelated exports do not prevent an explicit peering identity.
                Case {
                    scenario: "unrelated exports",
                    input: (vec![target(8)], vec![]),
                    expect: Outcome::Yields(()),
                },
                // An unconditional shared tag would import the other VPC's routes.
                Case {
                    scenario: "shared unconditional export",
                    input: (vec![target(7)], vec![]),
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
                // Prefix-specific tags are equally unsafe even without an unconditional export.
                Case {
                    scenario: "shared conditional export",
                    input: (vec![], vec![target(7)]),
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
            ],
            |(exports, conditional_exports)| {
                let owner = VpcId::from(uuid::Uuid::from_u128(1));
                let other = VpcId::from(uuid::Uuid::from_u128(2));
                let policies = HashMap::from([(
                    other,
                    ResolvedPolicy {
                        targets: RouteTargets {
                            imports: vec![],
                            exports: exports.into_iter().map(Into::into).collect(),
                            import_automatically: false,
                        },
                        peer_identity: vec![],
                        conditional_exports: conditional_exports
                            .into_iter()
                            .map(Into::into)
                            .collect(),
                    },
                )]);
                validate_peer_identity(owner, &[target(7).into()], &policies)
                    .map_err(|error| tonic::Status::from(error).code())
            },
        );
    }

    /// Provider additions cannot bypass the isolation proof used for retained prefix reuse.
    #[test]
    fn prefix_reuse_rejects_provider_sharing() {
        let provider = VpcId::from(uuid::Uuid::from_u128(1));
        let duplicate = VpcId::from(uuid::Uuid::from_u128(2));
        check_cases(
            [
                // A policy on an unrelated VPC remains usable beside isolated duplicate space.
                Case {
                    scenario: "unrelated membership",
                    input: (provider, vec![target(10)], vec![target(10)]),
                    expect: Outcome::Yields(()),
                },
                // Restart must reject a duplicate owner even if no new prefix admission runs.
                Case {
                    scenario: "duplicate owner",
                    input: (duplicate, vec![], vec![]),
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
                // A third VPC's imports are not represented by the authorized peering graph.
                Case {
                    scenario: "provider imports duplicate",
                    input: (provider, vec![target(8)], vec![]),
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
                // Prefix-specific exports can expose the same address space through another tag.
                Case {
                    scenario: "provider imports conditional export",
                    input: (provider, vec![target(9)], vec![]),
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
                // Exporting a duplicate owner's import tag also defeats its isolated membership.
                Case {
                    scenario: "provider exports to duplicate",
                    input: (provider, vec![], vec![target(7)]),
                    expect: Outcome::FailsWith(tonic::Code::FailedPrecondition),
                },
            ],
            |(provider_id, imports, exports)| {
                let policies = HashMap::from([(
                    provider_id,
                    ProviderRouteTargetPolicy {
                        mode: ProviderRouteTargetMode::Preserve,
                        imports: Some(imports),
                        exports: Some(exports),
                        peer_identity: vec![],
                    },
                )]);
                let resolved = HashMap::from([(
                    duplicate,
                    ResolvedPolicy {
                        targets: RouteTargets {
                            imports: vec![target(7).into()],
                            exports: vec![target(8).into()],
                            import_automatically: true,
                        },
                        peer_identity: vec![],
                        conditional_exports: vec![target(9).into()],
                    },
                )]);
                validate_prefix_reuse(&[duplicate], &policies, &resolved)
                    .map_err(|error| tonic::Status::from(error).code())
            },
        );
    }
}
