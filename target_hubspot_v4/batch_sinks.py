"""Stream-specific batch fallback sinks."""

from target_hubspot_v4.batch_client import HubspotBatchSink


class CommunicationsFallbackSink(HubspotBatchSink):
    """Batched communications upserted by HubSpot's unique activity ID."""

    @property
    def skip_staging_lookup(self) -> bool:
        return True

    @property
    def batch_id_property(self) -> str:
        return "hs_unique_id"


class ContactsFallbackSink(HubspotBatchSink):
    """Batched fallback sink for HubSpot contacts."""

    @property
    def skip_staging_lookup(self) -> bool:
        return True

    @property
    def batch_id_property(self) -> str:
        return (self.lookup_fields or ["email"])[0]


class CompaniesFallbackSink(HubspotBatchSink):
    """Batched fallback sink for HubSpot companies."""

    @property
    def supports_batch_create(self) -> bool:
        return True

    @property
    def batch_id_property(self) -> str:
        if self.lookup_fields:
            return self.lookup_fields[0]
        return "name"
