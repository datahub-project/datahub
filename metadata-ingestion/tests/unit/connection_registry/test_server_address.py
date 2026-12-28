from datahub.ingestion.connection_registry.address_grammar import server_address


def test_a_separate_port_is_added_to_a_host_without_one() -> None:
    assert server_address("db.example.com", 5440) == "db.example.com:5440"
    assert server_address("db.example.com", "5440") == "db.example.com:5440"


def test_a_host_keeps_its_own_port() -> None:
    assert server_address("db.example.com:5432", 5440) == "db.example.com:5432"


def test_a_missing_port_reported_as_zero_or_negative_is_no_port() -> None:
    # Tableau reports a missing port as -1 and Looker as 0 or -1.
    assert server_address("db.example.com", -1) == "db.example.com"
    assert server_address("db.example.com", "0") == "db.example.com"
    assert server_address("db.example.com", "abc") == "db.example.com"


def test_an_ipv6_host_is_bracketed() -> None:
    # The registry key reads a bare IPv6 literal's last group as a port.
    assert server_address("2001:db8::1", 5432) == "[2001:db8::1]:5432"
    assert server_address("[2001:db8::1]:5433", 5432) == "[2001:db8::1]:5433"


def test_no_host_is_no_address() -> None:
    assert server_address("  ", 5432) is None
