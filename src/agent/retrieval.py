"""Small dependency-free hashed vector index for trusted, versioned domain knowledge."""

import hashlib
import math
import re
from collections import Counter
from dataclasses import dataclass

from src.migration.contracts import TABLES

KNOWLEDGE = {
    "business_glossary": (
        "Customer mart has one row per customer, segment and city. Balance and spend are integer "
        "cents, transaction_count counts retained transactions, account_count counts accounts."
    ),
    "transaction_glossary": (
        "Transaction mart has one row per transaction, including late arriving transactions. "
        "event_date is event time, channel is card, upi or web. amount_cents is integer cents."
    ),
    "dq_runbook": (
        "dq_metrics records checks by batch, entity and source. FAIL with ERROR blocks migration, "
        "WARN records source issues for triage. required_email_missing applies to CRM customers. "
        "Check duplicate keys, schema_drift, volume_change_exceeds_50_percent and orphan keys. "
        "Investigate source replay, field contract changes, ingestion lag and upstream null spikes."
    ),
    "governance": (
        "Only customer_mart, transaction_mart and dq_metrics may be queried. No direct customer "
        "emails or raw PII are published. Use unqualified table names and report cents explicitly."
    ),
}


def vectorize(text: str) -> Counter[int]:
    tokens = re.findall(r"[a-z0-9]+", text.lower())
    features = tokens + ["_".join(pair) for pair in zip(tokens, tokens[1:])]
    return Counter(
        int.from_bytes(hashlib.blake2b(t.encode(), digest_size=4).digest(), "big") % 2048
        for t in features
    )


def cosine(a: Counter[int], b: Counter[int]) -> float:
    numerator = sum(value * b[key] for key, value in a.items())
    denominator = math.sqrt(sum(v * v for v in a.values()) * sum(v * v for v in b.values()))
    return numerator / denominator if denominator else 0.0


@dataclass(frozen=True)
class Document:
    name: str
    text: str
    vector: Counter[int]


class VectorIndex:
    def __init__(self):
        documents = dict(KNOWLEDGE)
        documents.update(
            {
                name: f"Schema {name}: "
                + ", ".join(f"{col} {kind}" for col, kind in contract.columns.items())
                for name, contract in TABLES.items()
            }
        )
        self.documents = [Document(name, text, vectorize(text)) for name, text in documents.items()]

    def retrieve(self, question: str, k: int = 4) -> list[Document]:
        query = vectorize(question)
        return sorted(self.documents, key=lambda d: cosine(query, d.vector), reverse=True)[:k]

    def context(self, question: str) -> str:
        return "\n".join(
            f"[{document.name}] {document.text}" for document in self.retrieve(question)
        )
