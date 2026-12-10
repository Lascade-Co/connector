from typing import Any

import dlt

from pipelines.esim.sources import make_full_refresh_resource, make_incremental_resource


@dlt.source(name="push_analytics")
def push_analytics(base_url: str, api_key: str, datasets: list[dict[str, Any]]):
    for config in datasets:
        resource_factory = (
            make_incremental_resource
            if config.get("watermark_field") is not None
            else make_full_refresh_resource
        )
        yield resource_factory(
            dataset_name=config["name"],
            config=config,
            base_url=base_url,
            api_key=api_key,
            endpoint=config["endpoint"],
            label="push",
        )()
