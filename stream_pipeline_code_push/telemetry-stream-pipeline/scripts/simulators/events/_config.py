"""Identity for the events simulators (shasta + cgw)."""

SERIAL      = "020000000013"
IDENTITY_ID = "00000001-0000-0000-0000-000000000001"
USER_NAME   = "User"
EMAIL       = "user1@example.com"
INFRA_NAME  = "AP-Da0"

# CGW only. shasta events don't carry cloud-header.
CLOUD_HEADER = {
    "shasta-infra":          1000,
    "shasta-infra-category": 1,       # 1 = AP, 2 = Switch
    "shasta-org":            100,
    "shasta-site-venue":     500,
    "shasta-venue":          500,
}
