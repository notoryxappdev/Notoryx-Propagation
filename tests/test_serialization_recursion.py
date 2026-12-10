import pytest

from notoryx_propagation.serialization import decode_envelope


def test_decoder_normalizes_excessive_json_nesting_to_value_error():
    deeply_nested = "[" * 2000 + "]" * 2000

    with pytest.raises(ValueError, match="invalid serialized envelope"):
        decode_envelope(deeply_nested)
