"""Common metadata for advisory input contract inspection.

No dispatch, authorization, command transformation or historical recovery.
The individual inspectors retain their original versioned result contracts.
"""


def inspection_base(contract):
    return {"contract": contract,
            "inspection_metadata_contract": "registry.advisory-request-inspection.v1",
            "execution_performed": False, "execution_authorized": False,
            "authorization_verified": False, "request_modified": False,
            "automatic_retry": False}
