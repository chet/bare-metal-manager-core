/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

use async_trait::async_trait;
use bmc_platform::{
    Bios, BiosAttributePattern, BiosSettings, BiosStatus, BootInterfaceSelector, DriverOutcome,
    FixedBiosSettings, HPE_IPV6_BOOT_POLICY, IpAddressFamily, OpCx, PlatformError,
};
use nv_redfish::core::{ActionError, Bmc};
use serde_json::json;

use crate::bios::attributes::BiosAttribute;
use crate::bios::standard::StandardBios;
use crate::bios::support::{compare, exact, expected, settings};
use crate::resources::RedfishResourcesExt as _;

/// HPE iLO BIOS behavior: staged settings are left in place rather than
/// reverted, and the TPM is cleared through BIOS attributes.
pub(crate) struct IloBios;

/// The virtualization keys differ by CPU vendor, so each BIOS reports only
/// some of them.
const ATTRIBUTES: &[BiosAttribute] = &[
    BiosAttribute::string("IntelProcVtd", "Enabled"),
    BiosAttribute::string("ProcAmdIoVt", "Enabled"),
    BiosAttribute::string("ProcVirtualization", "Enabled"),
    BiosAttribute::string("Dhcpv4", "Enabled"),
    BiosAttribute::string("HttpSupport", "Auto"),
];

const TPM_OPERATION: &str = "Tpm2Operation";
const TPM_VISIBILITY: &str = "TpmVisibility";

fn tpm_clear() -> BiosSettings {
    settings([
        (TPM_OPERATION, json!("Clear")),
        (TPM_VISIBILITY, json!("Visible")),
    ])
}

fn reserved() -> FixedBiosSettings {
    FixedBiosSettings::new(
        exact(ATTRIBUTES).chain([TPM_OPERATION, TPM_VISIBILITY].map(BiosAttributePattern::Exact)),
    )
}

/// iLO may omit inactive network settings. For IPv6 they are required even
/// when absent, and take precedence over the site's BIOS profile. IPv4 keeps
/// the site's choices for the IPv6-specific settings.
fn expected_for_family(
    current: &BiosSettings,
    profile: &BiosSettings,
    family: IpAddressFamily,
) -> BiosSettings {
    let mut desired = expected(ATTRIBUTES, current, profile, &reserved());
    if family == IpAddressFamily::Ipv6 {
        for (key, value) in HPE_IPV6_BOOT_POLICY {
            desired.attributes.insert(key.into(), value.into());
        }
    }
    desired
}

#[async_trait]
impl<B: Bmc> Bios<B> for IloBios
where
    B::Error: ActionError,
{
    fn standard(&self) -> &dyn Bios<B> {
        &StandardBios
    }

    fn reserved_bios_attributes(&self) -> FixedBiosSettings {
        let mut fixed = reserved();
        fixed.extend(FixedBiosSettings::new(
            HPE_IPV6_BOOT_POLICY.map(|(key, _)| BiosAttributePattern::Exact(key)),
        ));
        fixed
    }

    fn supports_ipv6_http_boot(&self) -> bool {
        true
    }

    async fn apply(
        &self,
        cx: &OpCx<'_, B>,
        profile: &BiosSettings,
        boot_interface: Option<&BootInterfaceSelector>,
    ) -> Result<DriverOutcome, PlatformError> {
        self.apply_for_family(cx, profile, boot_interface, IpAddressFamily::Ipv4)
            .await
    }

    async fn apply_for_family(
        &self,
        cx: &OpCx<'_, B>,
        profile: &BiosSettings,
        _boot_interface: Option<&BootInterfaceSelector>,
        family: IpAddressFamily,
    ) -> Result<DriverOutcome, PlatformError> {
        let current = cx.current_bios_settings().await?;
        let mut settings = expected_for_family(&current, profile, family);
        settings.attributes.extend(tpm_clear().attributes);
        cx.stage_bios_attributes(&settings.attributes).await
    }

    async fn status(
        &self,
        cx: &OpCx<'_, B>,
        profile: &BiosSettings,
        boot_interface: Option<&BootInterfaceSelector>,
    ) -> Result<BiosStatus, PlatformError> {
        self.status_for_family(cx, profile, boot_interface, IpAddressFamily::Ipv4)
            .await
    }

    async fn status_for_family(
        &self,
        cx: &OpCx<'_, B>,
        profile: &BiosSettings,
        _boot_interface: Option<&BootInterfaceSelector>,
        family: IpAddressFamily,
    ) -> Result<BiosStatus, PlatformError> {
        let current = cx.current_bios_settings().await?;
        Ok(compare(
            &current,
            &expected_for_family(&current, profile, family),
        ))
    }

    async fn clear_pending(&self, _cx: &OpCx<'_, B>) -> Result<DriverOutcome, PlatformError> {
        Ok(DriverOutcome::complete())
    }

    async fn clear_tpm(&self, cx: &OpCx<'_, B>) -> Result<DriverOutcome, PlatformError> {
        cx.stage_bios_attributes(&tpm_clear().attributes).await
    }
}

#[cfg(test)]
mod tests {
    use bmc_platform::BiosDiff;
    use carbide_test_support::Outcome::Yields;
    use carbide_test_support::{Case, check_cases_async};

    use super::*;
    use crate::bios::support::assert_apply_requests_tpm_clear;
    use crate::test_support::{Fixture, body, path};

    /// A site can choose static IPv6 settings for IPv4 provisioning. When the
    /// host must boot over IPv6, iLO needs the DHCP policy even if its active
    /// BIOS does not report the four network attributes yet.
    #[tokio::test]
    async fn ipv6_requires_and_stages_the_network_policy_missing_from_active_bios() {
        let bmc = Fixture::new("HPE", "", "1", "1")
            .bios("1", json!({"ProcVirtualization": "Enabled"}), json!({}))
            .build()
            .await;
        let cx = bmc.cx().await;
        let profile = settings([("Ipv6ConfigPolicy", json!("Static"))]);
        let missing = |attributes: &[(&str, &str)]| BiosStatus {
            is_applied: false,
            differences: attributes
                .iter()
                .map(|(key, value)| BiosDiff {
                    key: (*key).into(),
                    expected: json!(value),
                    actual: None,
                })
                .collect(),
        };
        check_cases_async(
            [
                Case {
                    scenario: "IPv4 keeps the site profile",
                    input: IpAddressFamily::Ipv4,
                    expect: Yields(missing(&[("Ipv6ConfigPolicy", "Static")])),
                },
                Case {
                    scenario: "IPv6 requires its four network settings",
                    input: IpAddressFamily::Ipv6,
                    expect: Yields(missing(&[
                        ("Dhcpv4", "Enabled"),
                        ("HttpSupport", "Auto"),
                        ("Ipv6ConfigPolicy", "Automatic"),
                        ("PrebootNetworkEnvPolicy", "Auto"),
                    ])),
                },
            ],
            |family| IloBios.status_for_family(&cx, &profile, None, family),
        )
        .await;
        assert!(bmc.writes().is_empty());

        IloBios
            .apply_for_family(&cx, &profile, None, IpAddressFamily::Ipv6)
            .await
            .expect("stage IPv6 policy and commissioning settings");
        let writes = bmc.writes();
        assert_eq!(writes.len(), 1);
        assert_eq!(path(&writes[0]), "/redfish/v1/Systems/1/Bios/Settings");
        assert_eq!(
            body(&writes[0]),
            json!({"Attributes": {
                "Dhcpv4": "Enabled", "HttpSupport": "Auto",
                "Ipv6ConfigPolicy": "Automatic", "PrebootNetworkEnvPolicy": "Auto",
                "Tpm2Operation": "Clear", "TpmVisibility": "Visible",
            }})
        );
    }

    /// Setup clears the TPM on this platform, and the clear request's TPM
    /// values win over a profile's.
    #[tokio::test]
    async fn apply_requests_a_tpm_clear_status_does_not_compare() {
        assert_apply_requests_tpm_clear(
            &IloBios,
            ATTRIBUTES,
            json!({"TpmVisibility": "Hidden"}),
            json!({"Tpm2Operation": "NoAction"}),
            json!({"Tpm2Operation": "Clear", "TpmVisibility": "Visible"}),
        )
        .await;
    }
}
