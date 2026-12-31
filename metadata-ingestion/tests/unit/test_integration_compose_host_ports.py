from pathlib import Path
from typing import Iterator, List, Tuple

import yaml

INTEGRATION_DIR = Path(__file__).parents[1] / "integration"

# Linux hands out local ports for outgoing connections from this range
# (net.ipv4.ip_local_port_range). A container that publishes a fixed host port in
# it fails to start whenever some connection on the CI runner holds that port
# ("address already in use").
EPHEMERAL_PORTS = range(32768, 61000)


def _published_host_ports(compose_file: Path) -> Iterator[Tuple[str, int]]:
    compose = yaml.safe_load(compose_file.read_text()) or {}
    for service_name, service in (compose.get("services") or {}).items():
        for mapping in service.get("ports") or []:
            if isinstance(mapping, dict):
                published = mapping.get("published")
            else:
                parts = str(mapping).split("/")[0].split(":")
                published = parts[-2] if len(parts) >= 2 else None
            if published is not None and str(published).isdigit():
                yield service_name, int(published)


def test_integration_containers_publish_no_host_port_in_ephemeral_range() -> None:
    offenders: List[str] = [
        f"{compose_file.relative_to(INTEGRATION_DIR)}: {service} publishes {port}"
        for compose_file in sorted(INTEGRATION_DIR.rglob("docker-compose*.y*ml"))
        for service, port in _published_host_ports(compose_file)
        if port in EPHEMERAL_PORTS
    ]
    assert not offenders, "Publish these on a host port below 32768: " + "; ".join(
        offenders
    )
