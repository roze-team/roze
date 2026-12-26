// Exact management permissions from YA .api contracts, for older RPC peers.
pub(crate) const ADMIN_PERMISSIONS: &[&str] = &[
    "merchant:after-sale:read",
    "merchant:after-sale:receive",
    "merchant:after-sale:review",
    "merchant:application:create",
    "merchant:application:read",
    "merchant:catalog:read",
    "merchant:comment:moderate",
    "merchant:comment:read",
    "merchant:comment:reply",
    "merchant:hospital:read",
    "merchant:hospital:select",
    "merchant:hospital:supply:read",
    "merchant:hospital:write",
    "merchant:operator:read",
    "merchant:operator:write",
    "merchant:order:read",
    "merchant:overview:read",
    "merchant:role:read",
    "merchant:role:write",
    "platform:activity:moderate",
    "platform:activity:read",
    "platform:activity:write",
    "platform:catalog:moderate",
    "platform:catalog:read",
    "platform:content:read",
    "platform:liability:decide",
    "platform:liability:read",
    "platform:merchant:annual-fee:update",
    "platform:merchant:audit:read",
    "platform:merchant:hospital:list",
    "platform:merchant:list",
    "platform:merchant:qualification:read",
    "platform:merchant:qualification:sweep",
    "platform:merchant:qualification:update",
    "platform:merchant:read",
    "platform:merchant:review",
    "platform:merchant:status:update",
    "platform:orders:read",
    "platform:overview:read",
    "platform:refund:create",
    "platform:refund:read",
    "platform:withdrawal:decide",
    "platform:withdrawal:read",
    "settlement:adjustment:read",
    "settlement:balance:read",
    "settlement:liability:read",
    "settlement:statement:create",
    "settlement:statement:read",
    "settlement:withdrawal:create",
    "settlement:withdrawal:read",
];

#[cfg(test)]
mod admin_permission_compat_tests {
    use crate::{AuthContext, Context};
    fn identity(role: &str) -> AuthContext {
        AuthContext {
            subject: "1".into(),
            roles: vec![role.into()],
            tenant: None,
        }
    }
    #[test]
    fn only_authenticated_admin_with_full_marker_gets_named_permissions() {
        let admin = Context::background()
            .with_auth(identity("admin"))
            .with_permissions(["*:*:*"]);
        assert!(
            admin.has_permissions(["platform:merchant:list", "platform:merchant:hospital:list"])
        );
        assert!(!admin.has_permissions([""]));
        assert!(!admin.has_permissions(["  "]));
        assert!(admin.has_permissions(["future:resource:read"]));
        assert!(!admin
            .with_auth(identity("operator"))
            .has_permissions(["platform:merchant:list"]));
        assert!(!Context::background()
            .with_permissions(["*:*:*"])
            .has_permissions(["platform:merchant:list"]));
        assert!(!Context::background()
            .with_auth(identity("operator"))
            .with_permissions(["*:*:*"])
            .has_permissions(["platform:merchant:list"]));
        assert!(!Context::background()
            .with_auth(identity("admin"))
            .with_permissions(["platform:*"])
            .has_permissions(["platform:merchant:list"]));
        assert!(!Context::background()
            .with_auth(identity("admin"))
            .has_permissions(["platform:merchant:list"]));
        let ordinary = Context::background()
            .with_auth(identity("operator"))
            .with_permissions(["platform:merchant:list"]);
        assert!(ordinary.has_permissions(["platform:merchant:list"]));
        assert!(!ordinary.has_permissions(["platform:merchant:list", "platform:merchant:review"]));
    }
}

#[cfg(test)]
mod admin_permission_propagation_tests {
    use crate::{AuthContext, Context};
    #[test]
    fn self_service_permissions_are_only_propagated_when_explicit() {
        let admin = Context::background().with_auth(AuthContext {
            subject: "1".into(),
            roles: vec!["admin".into()],
            tenant: None,
        });
        for name in ["merchant:context:list", "merchant:context:select"] {
            assert!(!admin.with_permissions(["*:*:*"]).has_permissions([name]));
            assert!(admin
                .with_permissions(["*:*:*", name])
                .has_permissions([name]));
            assert!(!admin
                .with_permissions(["*:*:*"])
                .permissions()
                .iter()
                .any(|p| p == name));
            assert!(admin
                .with_permissions(["*:*:*", name])
                .permissions()
                .iter()
                .any(|p| p == name));
        }
    }

    #[test]
    fn full_admin_expands_explicit_permissions_for_legacy_rpc_peers() {
        let admin = Context::background()
            .with_auth(AuthContext {
                subject: "1".into(),
                roles: vec!["admin".into()],
                tenant: None,
            })
            .with_permissions(["*:*:*"]);
        assert_eq!(
            admin.permissions().len(),
            super::ADMIN_PERMISSIONS.len() + 1
        );
        let headers = admin.propagation_headers();
        let wire = &headers[&format!(
            "{}{}",
            crate::METADATA_HEADER_PREFIX,
            crate::PERMISSIONS_METADATA_KEY
        )];
        assert_eq!(wire, &admin.permissions().join(","));
        for required in [
            "platform:activity:write",
            "platform:content:read",
            "platform:orders:read",
        ] {
            assert_eq!(
                wire.split(',').filter(|p| *p == required).count(),
                1,
                "{required}"
            );
        }
        let restored = Context::from_propagation_headers(&headers);
        assert_eq!(
            restored.permissions().len(),
            super::ADMIN_PERMISSIONS.len() + 1
        );
        assert!(super::ADMIN_PERMISSIONS
            .iter()
            .all(|p| restored.permissions().iter().any(|owned| owned == p)));
        assert!(restored
            .permissions()
            .iter()
            .any(|p| p == "platform:merchant:hospital:list"));
        assert!(restored
            .permissions()
            .iter()
            .any(|p| p == "platform:overview:read"));
        let ordinary = Context::background()
            .with_auth(AuthContext {
                subject: "2".into(),
                roles: vec!["operator".into()],
                tenant: None,
            })
            .with_permissions(["merchant:order:read"]);
        assert_eq!(ordinary.permissions(), vec!["merchant:order:read"]);
    }
}
