from cdc_lakehouse.contracts import validate_contract
from cdc_lakehouse.demo import scenario


def test_all_demo_events_respect_contract():
    for event in scenario():
        validate_contract(event)
