
import json
from typing import Any, Literal

from pydantic import BaseModel, Field

from agent.llm import llm


# ============================================================
# 1. LLM RESPONSE MODEL
# ============================================================

class BusinessKeyRecommendation(BaseModel):

    recommendation_status: Literal[
        "RECOMMENDED",
        "NO_RECOMMENDATION",
        "REVIEW_REQUIRED"
    ]

    recommended_key: list[str] = Field(default_factory=list)

    confidence: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0
    )

    reasoning: str = ""

    alternatives: list[list[str]] = Field(
        default_factory=list
    )

    warnings: list[str] = Field(default_factory=list)


# ============================================================
# 2. PREPARE CANDIDATE INFORMATION
# ============================================================

def prepare_business_key_context(state):

    profile = state.get("profile_result") or {}

    profile_columns = profile.get("columns") or {}

    total_rows = (
        profile.get("total_rows")
        or state.get("total_rows")
        or 0
    )

    candidates = state.get("business_key_candidates") or []

    comparison = (
        state.get("comparison_results")
        or state.get("comparison_result")
        or {}
    )

    value_comparison = comparison.get("value_comparison") or {}

    comparison_candidates = (
        value_comparison.get("candidate_columns") or []
    )

    candidate_names = set()
    candidate_types = {}

    for candidate in candidates:

        if isinstance(candidate, str):
            candidate_names.add(candidate)

        elif isinstance(candidate, dict):

            name = candidate.get("column_name")

            if name:
                candidate_names.add(name)

                candidate_types[name] = {
                    "previous_type": candidate.get("previous_type"),
                    "current_type": candidate.get("current_type")
                }

    for candidate in comparison_candidates:

        if not isinstance(candidate, dict):
            continue

        name = candidate.get("column_name")

        if name:
            candidate_names.add(name)

            candidate_types[name] = {
                "previous_type": candidate.get("previous_type"),
                "current_type": candidate.get("current_type")
            }

    candidate_names = sorted(candidate_names)

    if not candidate_names:

        return {
            "total_rows": total_rows,
            "columns": [],
            "error": "No candidate columns were supplied."
        }

    column_evidence = []

    for column_name in candidate_names:

        column_profile = profile_columns.get(column_name, {})

        type_information = candidate_types.get(column_name, {})

        column_evidence.append({

            "column_name": column_name,

            "previous_type": type_information.get("previous_type"),

            "current_type": type_information.get("current_type"),

            "profile_type": column_profile.get("profile_type"),

            "null_count": column_profile.get("null_count"),

            "null_percentage": column_profile.get("null_percentage"),

            "unique_count": column_profile.get("unique_count"),

            "duplicate_value_count": column_profile.get(
                "duplicate_value_count"
            ),

            "total_count": column_profile.get("total_count")
        })

    return {
        "total_rows": total_rows,
        "columns": column_evidence
    }


# ============================================================
# 3. EXTRACT JSON FROM LLM RESPONSE
# ============================================================

def extract_json_response(response):

    content = response.content

    if isinstance(content, list):

        text_parts = []

        for item in content:

            if isinstance(item, dict):
                text_parts.append(str(item.get("text", "")))

            else:
                text_parts.append(str(item))

        content = "\n".join(text_parts)

    content = str(content).strip()

    decoder = json.JSONDecoder()

    for index, character in enumerate(content):

        if character == "{":

            try:
                result, _ = decoder.raw_decode(content[index:])

                if not isinstance(result, dict):
                    continue

                return result

            except json.JSONDecodeError:
                continue

    raise ValueError(
        "LLM did not return a valid JSON object."
    )


# ============================================================
# 4. NORMALIZE LLM RESPONSE
# ============================================================

def normalize_llm_response(response_data):
    """
    Normalize common LLM formatting variations
    before Pydantic validation.

    Accepted alternatives:

    ["customer_name", "email"]

    or:

    [["customer_name"], ["email"]]

    Both become:

    [["customer_name"], ["email"]]
    """

    if not isinstance(response_data, dict):
        raise ValueError("LLM response must be a JSON object.")

    response_data = response_data.copy()

    alternatives = response_data.get("alternatives", [])

    if alternatives is None:
        alternatives = []

    if not isinstance(alternatives, list):
        raise ValueError("LLM alternatives must be a list.")

    normalized_alternatives = []

    for alternative in alternatives:

        # Single column returned as a string.
        if isinstance(alternative, str):

            normalized_alternatives.append([alternative])

        # Composite key returned as a list.
        elif isinstance(alternative, list):

            if not alternative:
                continue

            if not all(
                isinstance(column, str)
                for column in alternative
            ):
                raise ValueError(
                    "Alternative key must contain column names."
                )

            normalized_alternatives.append(alternative)

        else:
            raise ValueError(
                "Invalid alternative format returned by LLM."
            )

    response_data["alternatives"] = normalized_alternatives

    return response_data


# ============================================================
# 5. VALIDATE LLM RECOMMENDATION
# ============================================================

def validate_llm_recommendation(
    recommendation,
    candidate_columns
):

    allowed_columns = {
        str(column).strip().lower(): str(column)
        for column in candidate_columns
    }

    def validate_key(key, label):

        if not isinstance(key, list) or not key:
            raise ValueError(
                f"{label} must contain at least one column."
            )

        normalized_key = [
            str(column).strip().lower()
            for column in key
        ]

        if any(not column for column in normalized_key):
            raise ValueError(
                f"{label} contains an empty column name."
            )

        if len(normalized_key) != len(set(normalized_key)):
            raise ValueError(
                f"{label} contains repeated columns."
            )

        invalid_columns = [
            column
            for column in normalized_key
            if column not in allowed_columns
        ]

        if invalid_columns:
            raise ValueError(
                f"{label} contains invalid candidate columns: "
                + ", ".join(invalid_columns)
            )

        return [
            allowed_columns[column]
            for column in normalized_key
        ]

    if recommendation.recommended_key:

        recommendation.recommended_key = validate_key(
            recommendation.recommended_key,
            "Recommended key"
        )

    for index, alternative in enumerate(
        recommendation.alternatives
    ):

        recommendation.alternatives[index] = validate_key(
            alternative,
            f"Alternative {index + 1}"
        )

    if (
        recommendation.recommendation_status == "NO_RECOMMENDATION"
        and recommendation.recommended_key
    ):
        raise ValueError(
            "NO_RECOMMENDATION cannot contain a recommended key."
        )

    if (
        recommendation.recommendation_status == "RECOMMENDED"
        and not recommendation.recommended_key
    ):
        raise ValueError(
            "RECOMMENDED status requires a recommended key."
        )

    return recommendation


# ============================================================
# 6. BUSINESS KEY RECOMMENDATION AGENT
# ============================================================

def recommend_business_key(state):
    """
    LLM recommends a possible business key.

    Python validates the recommendation against
    actual Databricks data separately.

    Analyst approval is mandatory.
    """

    try:

        # ----------------------------------------------------
        # A. PREPARE EVIDENCE
        # ----------------------------------------------------

        context = prepare_business_key_context(state)

        if context.get("error"):

            return {
                "business_key_recommendation": {
                    "status": "NO_RECOMMENDATION",
                    "recommended_key": [],
                    "confidence": 0.0,
                    "reasoning": context["error"],
                    "alternatives": [],
                    "warnings": [],
                    "analyst_approval_required": True,
                    "analyst_approved": False
                }
            }

        candidate_columns = [
            item["column_name"]
            for item in context["columns"]
        ]

        # ----------------------------------------------------
        # B. BUILD SYSTEM PROMPT
        # ----------------------------------------------------

        system_prompt = """
You are the Business Key Recommendation Agent
for NEXUS AI, a data quality assistant.

Your task is to recommend a suitable business key
using supplied column metadata and profiling evidence.

RULES:

1. A business key identifies a record uniquely.

2. Prefer meaningful business identifiers.

3. Do not assume a column is a key just because
   its name contains ID.

4. Consider composite keys when appropriate.

5. Use only the supplied candidate columns.

6. Never invent column names.

7. Consider NULL percentage and uniqueness evidence.

8. Do not claim a key is validated.
   Python performs actual NULL and uniqueness checks.

9. If evidence is insufficient, return
   NO_RECOMMENDATION or REVIEW_REQUIRED.

10. Never approve your own recommendation.

IMPORTANT JSON FORMAT:

Return ONLY valid JSON.

Use this exact structure:

{
    "recommendation_status": "RECOMMENDED",
    "recommended_key": ["customer_id"],
    "confidence": 0.90,
    "reasoning": "Explanation.",
    "alternatives": [
        ["email"],
        ["customer_id", "email"]
    ],
    "warnings": []
}

IMPORTANT:
Every item inside alternatives MUST be a list of
column names, even when the alternative has only
one column.

Allowed recommendation_status values:
RECOMMENDED
NO_RECOMMENDATION
REVIEW_REQUIRED
"""

        # ----------------------------------------------------
        # C. BUILD USER PROMPT
        # ----------------------------------------------------

        user_prompt = f"""
Analyze this dataset information.

DATASET INFORMATION:

{json.dumps(context, indent=2, default=str)}

CANDIDATE COLUMN NAMES:

{json.dumps(candidate_columns)}

Recommend the most suitable business key.

If the evidence is insufficient, do not guess.
Return NO_RECOMMENDATION.
"""

        # ----------------------------------------------------
        # D. CALL DATABRICKS LLM
        # ----------------------------------------------------

        response = llm.invoke([
            ("system", system_prompt),
            ("human", user_prompt)
        ])

        # ----------------------------------------------------
        # E. PARSE AND NORMALIZE RESPONSE
        # ----------------------------------------------------

        response_data = extract_json_response(response)

        response_data = normalize_llm_response(
            response_data
        )

        recommendation = BusinessKeyRecommendation.model_validate(
            response_data
        )

        # ----------------------------------------------------
        # F. VALIDATE COLUMN NAMES
        # ----------------------------------------------------

        recommendation = validate_llm_recommendation(
            recommendation,
            candidate_columns
        )

        # ----------------------------------------------------
        # G. PREPARE RESULT
        # ----------------------------------------------------

        recommendation_result = {

            "status": recommendation.recommendation_status,

            "recommended_key": recommendation.recommended_key,

            "confidence": recommendation.confidence,

            "reasoning": recommendation.reasoning,

            "alternatives": recommendation.alternatives,

            "warnings": recommendation.warnings,

            "analyst_approval_required": True,

            "analyst_approved": False
        }

        return {
            "business_key_recommendation": recommendation_result,
            "business_key_candidates": candidate_columns
        }

    except Exception as error:

        return {
            "business_key_recommendation": {

                "status": "ERROR",

                "recommended_key": [],

                "confidence": 0.0,

                "reasoning": str(error),

                "alternatives": [],

                "warnings": [
                    "LLM recommendation could not be completed."
                ],

                "analyst_approval_required": True,

                "analyst_approved": False
            }
        }


# ============================================================
# 7. SIMPLE LLM TEST
# ============================================================

if __name__ == "__main__":

    sample_state = {

        "total_rows": 1000,

        "business_key_candidates": [
            "customer_id",
            "email",
            "customer_name"
        ],

        "profile_result": {

            "total_rows": 1000,

            "columns": {

                "customer_id": {
                    "profile_type": "numeric",
                    "total_count": 1000,
                    "null_count": 0,
                    "null_percentage": 0.0,
                    "unique_count": 1000,
                    "duplicate_value_count": 0
                },

                "email": {
                    "profile_type": "categorical",
                    "total_count": 1000,
                    "null_count": 10,
                    "null_percentage": 1.0,
                    "unique_count": 980,
                    "duplicate_value_count": 10
                },

                "customer_name": {
                    "profile_type": "categorical",
                    "total_count": 1000,
                    "null_count": 5,
                    "null_percentage": 0.5,
                    "unique_count": 650,
                    "duplicate_value_count": 345
                }
            }
        }
    }

    result = recommend_business_key(sample_state)

    print("\nNEXUS AI BUSINESS KEY RECOMMENDATION")
    print("=" * 50)

    print(
        json.dumps(
            result,
            indent=4,
            default=str
        )
    )
