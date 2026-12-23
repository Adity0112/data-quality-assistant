
"""
NEXUS AI - BUSINESS KEY AGENT

Responsibilities:
1. Retrieve previous and current snapshot information.
2. Revalidate an existing approved business key.
3. Discover single-column and composite candidates.
4. Validate candidates using batched Databricks SQL.
5. Rank valid candidates.
6. Request explicit analyst approval.
7. Pass only a validated, approved key to Comparison Agent.

Full-table processing remains inside Databricks SQL.
"""

from typing import Any

from pipeline.snapshot_manager import (
    get_snapshot_info,
    validate_snapshot_id,
    validate_same_table_snapshots,
)

from pipeline.business_key_discovery import (
    discover_business_key_candidates,
)

from pipeline.business_key_validator import (
    validate_business_key_on_both_snapshots,
    validate_business_key_candidates,
)

from pipeline.business_key_registry import (
    get_saved_business_key,
    save_business_key,
    mark_business_key_validated,
    invalidate_business_key,
)


# ============================================================
# 1. NORMALIZE BUSINESS KEY
# ============================================================

def normalize_key_columns(value: Any) -> list[str]:
    """Convert supported business-key formats into a list."""

    if isinstance(value, str):
        value = [
            item.strip()
            for item in value.split(",")
            if item.strip()
        ]

    if isinstance(value, dict):
        column = (
            value.get("column_name")
            or value.get("name")
            or value.get("column")
        )

        return [str(column).strip()] if column else []

    if isinstance(value, (list, tuple)):
        columns = []

        for item in value:

            if isinstance(item, dict):
                column = (
                    item.get("column_name")
                    or item.get("name")
                    or item.get("column")
                )

                if column:
                    columns.append(str(column).strip())

            elif item:
                columns.append(str(item).strip())

        result = []
        seen = set()

        for column in columns:
            normalized = column.lower()

            if normalized not in seen:
                result.append(column)
                seen.add(normalized)

        return result

    return []


# ============================================================
# 2. BUILD HUMAN REVIEW CANDIDATES
# ============================================================

def build_human_review_candidates(candidates):
    """
    Build a unique list of columns for display.

    Full combinations remain available separately.
    """

    unique_columns = {}
    order = []

    for candidate in candidates:

        if isinstance(candidate, dict):
            columns = normalize_key_columns(
                candidate.get("key_columns")
                or candidate.get("columns")
            )
        else:
            columns = normalize_key_columns(candidate)

        for column in columns:

            normalized = column.strip().lower()

            if normalized not in unique_columns:

                unique_columns[normalized] = {
                    "column_name": column
                }

                order.append(normalized)

    return [
        unique_columns[column]
        for column in order
    ]


# ============================================================
# 3. CREATE APPROVAL RESPONSE
# ============================================================

def create_human_approval_response(
    state,
    candidates,
    validation_result,
    recommended_key=None,
    message=None
):
    """
    Send complete candidate combinations and validation
    results to Human Review.

    No new key is automatically approved.
    """

    valid_candidates = validation_result.get(
        "valid_candidates",
        []
    )

    return {
        "workflow_status": "WAITING_FOR_APPROVAL",

        "approval_required": True,

        "approval_type": "BUSINESS_KEY",

        "approval_request": {
            "type": "BUSINESS_KEY",

            "message": message or (
                "Please review and approve a business key."
            ),

            "candidate_columns": build_human_review_candidates(
                candidates
            ),

            "recommended_business_key": (
                recommended_key or []
            ),

            "valid_candidates": valid_candidates,

            "all_candidate_combinations": candidates,

            "candidate_validation_results": (
                validation_result.get(
                    "candidate_validation_results",
                    []
                )
            ),
        },

        "business_key_status": "HUMAN_REVIEW_REQUIRED",

        "business_key_candidates": (
            build_human_review_candidates(candidates)
        ),

        "business_key_candidate_combinations": candidates,

        "business_key_candidate_validation_results": (
            validation_result.get(
                "candidate_validation_results",
                []
            )
        ),

        "valid_business_key_candidates": valid_candidates,

        "recommended_business_key": recommended_key or [],

        "business_key_approved": False,

        "current_agent": "BUSINESS_KEY_AGENT",

        "next_agent": "HUMAN_REVIEW",
    }


# ============================================================
# 4. MAIN BUSINESS KEY AGENT
# ============================================================

def business_key_agent(state: dict) -> dict:

    print("\n" + "=" * 75)
    print("NEXUS AI - BUSINESS KEY AGENT")
    print("=" * 75)

    try:

        # ----------------------------------------------------
        # STEP 1: READ WORKFLOW INFORMATION
        # ----------------------------------------------------

        dataset_id = state.get("dataset_id")

        previous_snapshot_id = (
            state.get("previous_approved_snapshot_id")
            or state.get("previous_snapshot_id")
        )

        current_snapshot_id = state.get(
            "current_snapshot_id"
        )

        if not dataset_id:
            raise ValueError("Dataset ID is missing.")

        if not previous_snapshot_id or not current_snapshot_id:
            raise ValueError(
                "Previous or current snapshot ID is missing."
            )

        # ----------------------------------------------------
        # STEP 2: VALIDATE SNAPSHOT INFORMATION
        # ----------------------------------------------------

        previous_snapshot_id = validate_snapshot_id(
            previous_snapshot_id
        )

        current_snapshot_id = validate_snapshot_id(
            current_snapshot_id
        )

        if previous_snapshot_id == current_snapshot_id:
            raise ValueError(
                "Cannot compare a snapshot with itself."
            )

        validate_same_table_snapshots(
            previous_snapshot_id,
            current_snapshot_id
        )

        previous_info = get_snapshot_info(
            previous_snapshot_id
        )

        current_info = get_snapshot_info(
            current_snapshot_id
        )

        previous_table = previous_info.get(
            "snapshot_table"
        )

        current_table = current_info.get(
            "snapshot_table"
        )

        if not previous_table or not current_table:
            raise ValueError(
                "Physical snapshot table information is missing."
            )

        print("\nDataset ID:", dataset_id)
        print("Previous snapshot:", previous_snapshot_id)
        print("Current snapshot:", current_snapshot_id)
        print("Previous physical table:", previous_table)
        print("Current physical table:", current_table)

        # ----------------------------------------------------
        # STEP 3: REUSE AN APPROVED OR SAVED BUSINESS KEY
        # ----------------------------------------------------
        #
        # Order of preference:
        #   1. Key approved by the analyst in this run.
        #   2. Key saved earlier for this dataset (registry).
        #
        # A key is never trusted blindly: it is always revalidated
        # (NULLs + uniqueness) on BOTH snapshots before it is used.

        approved_key = normalize_key_columns(
            state.get("approved_business_key")
            or state.get("business_key_columns")
        )

        approved_this_run = (
            bool(approved_key)
            and state.get("business_key_approved") is True
        )

        key_source = "ANALYST_APPROVAL" if approved_this_run else None

        if not approved_this_run:

            saved_key = get_saved_business_key(dataset_id)

            if saved_key:
                approved_key = saved_key
                key_source = "SAVED_REGISTRY"

                print("\nFound saved business key for this dataset:")
                print(saved_key)

        if approved_key and key_source:

            print("\nRevalidating business key:")
            print(approved_key)

            existing_validation = (
                validate_business_key_on_both_snapshots(
                    previous_snapshot_table=previous_table,
                    current_snapshot_table=current_table,
                    key_columns=approved_key,
                )
            )

            if existing_validation["is_valid"]:

                print("\nBusiness key passed validation.")

                if key_source == "ANALYST_APPROVAL":
                    # Remember the key for future runs.
                    saved = save_business_key(
                        dataset_id=dataset_id,
                        key_columns=approved_key,
                        approved_by=state.get("approved_by"),
                        snapshot_id=current_snapshot_id,
                        note="Approved by analyst",
                    )

                    if saved:
                        print("Business key saved for future runs.")

                else:
                    mark_business_key_validated(dataset_id)
                    print(
                        "Reusing saved business key "
                        "(no analyst approval needed)."
                    )

                return {
                    "approved_business_key": approved_key,
                    "business_key_columns": approved_key,
                    "business_key_approved": True,
                    "business_key_source": key_source,

                    "business_key_validation_results": {
                        **existing_validation,
                        "validated_key": approved_key,
                        "key_source": key_source,
                    },

                    "business_key_status": "VALIDATED",

                    "workflow_status": "IN_PROGRESS",
                    "approval_required": False,
                    "approval_status": "NOT_REQUIRED",

                    "current_agent": "BUSINESS_KEY_AGENT",

                    "next_agent": "COMPARISON_AGENT",
                }

            print("\nBusiness key failed validation.")
            print(existing_validation["message"])

            if key_source == "SAVED_REGISTRY":
                invalidate_business_key(
                    dataset_id,
                    reason=existing_validation["message"],
                )
                print(
                    "Saved key marked INVALIDATED. "
                    "Discovering a new key..."
                )

            # Do not reuse a failed key.
            state = dict(state)

            state.pop("approved_business_key", None)
            state.pop("business_key_columns", None)

            state["business_key_approved"] = False

        # ----------------------------------------------------
        # STEP 4: DISCOVER CANDIDATES
        # ----------------------------------------------------

        print("\nDiscovering possible business keys...")

        candidates = discover_business_key_candidates(
            previous_snapshot_table=previous_table,
            current_snapshot_table=current_table,
        )

        if not candidates:

            print("\nNo candidate columns discovered.")

            return create_human_approval_response(
                state=state,
                candidates=[],
                validation_result={
                    "valid_candidates": [],
                    "candidate_validation_results": [],
                },
                message=(
                    "No common suitable columns were discovered. "
                    "Please consult the data owner about adding "
                    "a stable record identifier."
                ),
            )

        print(
            f"\nDiscovered {len(candidates)} candidate combinations."
        )

        # ----------------------------------------------------
        # STEP 5: BATCH VALIDATION
        # ----------------------------------------------------

        print(
            "\nValidating candidates against both snapshots..."
        )

        validation_result = validate_business_key_candidates(
            previous_snapshot_table=previous_table,
            current_snapshot_table=current_table,
            candidates=candidates,
        )

        valid_candidates = validation_result.get(
            "valid_candidates",
            []
        )

        invalid_candidates = validation_result.get(
            "invalid_candidates",
            []
        )

        print("\nTotal candidates:", validation_result.get(
            "total_candidates", 0
        ))

        print("Valid candidates:", len(valid_candidates))

        print("Invalid candidates:", len(invalid_candidates))

        # ----------------------------------------------------
        # STEP 6: NO VALID CANDIDATES
        # ----------------------------------------------------

        if not valid_candidates:

            print("\nNo candidate passed validation.")

            return create_human_approval_response(
                state=state,
                candidates=candidates,
                validation_result=validation_result,
                message=(
                    "No candidate passed NULL and uniqueness "
                    "validation in both snapshots. A stable "
                    "record identifier may need to be added "
                    "to the source data."
                ),
            )

        # ----------------------------------------------------
        # STEP 7: RANK VALID CANDIDATES
        # ----------------------------------------------------

        valid_candidates.sort(
            key=lambda item: (
                item.get("priority", 0),
                -len(item.get("key_columns", []))
            ),
            reverse=True,
        )

        best_candidate = valid_candidates[0]

        recommended_key = normalize_key_columns(
            best_candidate.get("key_columns")
        )

        print("\nRecommended business key:")
        print(recommended_key)

        print("\nOther valid candidates:")

        for candidate in valid_candidates[:10]:

            print(
                " -",
                candidate.get("key_columns"),
                "|",
                candidate.get("candidate_type"),
                "| Priority:",
                candidate.get("priority"),
            )

        # ----------------------------------------------------
        # STEP 8: HUMAN APPROVAL
        # ----------------------------------------------------

        print("\nSending recommendation to Human Review...")

        return create_human_approval_response(
            state=state,
            candidates=candidates,
            validation_result=validation_result,
            recommended_key=recommended_key,
            message=(
                "Business Key Agent discovered and validated "
                "possible business keys against both snapshots. "
                "Please review and explicitly approve one key."
            ),
        )

    except Exception as error:

        print("\nBUSINESS KEY AGENT ERROR")
        print(str(error))

        return {
            "workflow_status": "FAILED",

            "business_key_status": "ERROR",

            "error": str(error),
            "errors": [f"Business Key Agent Error: {error}"],

            "current_agent": "BUSINESS_KEY_AGENT",

            "next_agent": None,
        }
