## 5. Numbers NOT To Quote / Honest Limitations

Do NOT quote old eval numbers (0.22 relevancy, 0.70 precision, 4/10 declined) - they are superseded. Use final numbers above.
Do NOT claim 100% accuracy - eval is 25 questions, 23 chunks, 1.5B model, single corpus. Say "on 25-question eval" every time.
Do NOT claim thresholds generalize - calibrated on sample_docs only, 10 IN questions.
Do NOT claim producer-stop is tested with live producer - it is not.
Do NOT claim CI covers LLM - CI skips requires_ollama tests, LLM is local-only.
Do NOT claim relevancy is high - 0.34 overall is low, 0.72 on answered rows is the honest split. Relevancy is lexical heuristic, not human judgment.
Do NOT claim grounded = correct - 2 cases were grounded but wrong before docs fix. Say "citation check proves grounding, not correctness - fixed by disambiguating docs."

