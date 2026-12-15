"""Sanity-check the bge-reranker-large ONNX setup in ~10 seconds.

Prints the model's inputs and outputs, how one query/passage pair is
tokenized, and raw logits for:
1. the example pairs from BAAI's model card ("what is panda?" vs "hi" and vs
   the giant-panda passage): a working setup gives a clearly negative logit for
   "hi" and a clearly positive one for the panda passage;
2. a few benchmark clauses against their correct and an unrelated bullet,
   phrased as-is and through question templates, to see whether phrasing a JD
   requirement as a question changes the scores.

    uv run python scripts/check_reranker.py
"""

from __future__ import annotations

import math

from api.retrieval.rerank import BgeReranker, default_model_dir
from pipelines.envfile import load_env_files

PANDA = ("what is panda?", ["hi", "The giant panda (Ailuropoda melanoleuca), sometimes called a panda bear or "
                                  "simply panda, is a bear species endemic to China."])
PAIRS = [
    ("Experience migrating legacy Sybase databases to PostgreSQL",
     "Migrated a 2 TB Sybase ASE trade-booking database to PostgreSQL 15 with zero downtime, cutting licensing "
     "costs by $400K a year.",
     "Documented assessments, medication administration and care plans in Epic EHR."),
    ("CPA preferred", "Holds an active CPA license.", "Ran 40 Kubernetes clusters with Helm and Argo CD."),
    ("Lower our monthly cloud bill",
     "Cut cloud spend by 28% by rightsizing instances and moving batch jobs to spot capacity.",
     "Built the annual operating budget and monthly variance reports for department heads."),
]
TEMPLATES = ["{query}", "Does this resume bullet show: {query}?", "Which experience demonstrates: {query}"]


def sig(x: float) -> float:
    return 1 / (1 + math.exp(-x))


def main() -> None:
    load_env_files()
    r = BgeReranker(default_model_dir())
    r._load()
    print("inputs: ", [(i.name, i.shape, i.type) for i in r._session.get_inputs()])
    print("outputs:", [(o.name, o.shape, o.type) for o in r._session.get_outputs()])
    enc = r._tokenizer.encode(PANDA[0], PANDA[1][1])
    print("tokens: ", enc.tokens[:12], "...", enc.tokens[-3:], f"({len(enc.ids)} tokens)")

    print("\nmodel-card example (expect: 'hi' clearly negative, panda passage clearly positive)")
    for text, lg in zip(PANDA[1], r.logits(*PANDA), strict=True):
        print(f"  logit {lg:+7.3f}  sigmoid {sig(lg):.3f}  {text[:60]!r}")

    for template in TEMPLATES:
        r.query_template = template
        print(f"\ntemplate {template!r}   (right bullet vs unrelated bullet)")
        for clause, good, bad in PAIRS:
            g, b = r.logits(clause, [good, bad])
            print(f"  right {g:+7.3f} ({sig(g):.3f})   unrelated {b:+7.3f} ({sig(b):.3f})   {clause!r}")


if __name__ == "__main__":
    main()
