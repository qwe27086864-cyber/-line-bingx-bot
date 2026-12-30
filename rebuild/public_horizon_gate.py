"""Public test scheduling only: full 240-minute outcome standard unchanged.

A 90-minute opportunity window accommodates slow arrival of real signals.
No production config, quote budget, market, strategy, TTL or result threshold
changes; even 330 minutes cannot substitute time elapsed for actual results.
"""
FRAME_SECONDS=15
HORIZON_MINUTES=240
OPPORTUNITY_MINUTES=90
DURATION_FRAMES=(HORIZON_MINUTES+OPPORTUNITY_MINUTES)*60//FRAME_SECONDS

def passes(frames,restores,eligible_240,paper_outcomes):
    return (all(type(n) is int for n in (frames,restores,eligible_240,paper_outcomes))
            and frames==DURATION_FRAMES and restores==2 and eligible_240>0 and paper_outcomes>0)
