## 4. Key Numbers To Quote (Safe)

102 tests, 0 mocks in core pipeline (retrieval, rerank, citation, gate, refusal all run for real against Postgres + Ollama)
Hallucination rate 0.00 on 10 out-of-docs questions + 5 tricky questions
10/10 in-docs questions answered with valid citations, 0 declined (final)
Context precision 0.80, faithfulness 1.00
CI: green -> red -> green proof (catches real failures, not just green)
Fixed 3 silent declines by remapping wrong citation index instead of discarding correct answers
Reduced false declines from 3/10 to 0/10 without lowering thresholds
Improved context precision 0.70 -> 0.80 by fixing docs to match code

