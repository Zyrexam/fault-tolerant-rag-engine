## 7. Interview Talking Points (If Asked "What Was Hard?")

Hardest bug: Model cited wrong chunk number but fact was right. Stripping the citation threw away a correct answer. Fix was remapping, not lowering threshold.
Second hardest: Grounded-but-wrong answers. Citation check proves grounding, not correctness. Fix was docs disambiguation, not prompt tuning.
Threshold lesson: Midpoint calibration on tiny corpus is fragile (0.002 miss). OR gate is more robust than AND when you have two independent signals.
Testing lesson: CI green means nothing if it never goes red. Deliberately broke a test to prove CI catches failures.
Data lesson: If docs don't contain the answer, model will guess. If docs are ambiguous, small model will conflate. Fix data first.

