import unittest
from rebuild.public_horizon_gate import DURATION_FRAMES, FRAME_SECONDS, HORIZON_MINUTES, OPPORTUNITY_MINUTES, passes

class Domain(unittest.TestCase):
    def test_330_minutes_with_real_240_minute_horizon(self):
        self.assertEqual(DURATION_FRAMES,1320)
        self.assertEqual(DURATION_FRAMES*FRAME_SECONDS/60,HORIZON_MINUTES+OPPORTUNITY_MINUTES)
        self.assertEqual(HORIZON_MINUTES,240)
    def test_old_public_test_had_no_terminal_acceptance(self):
        self.assertFalse(passes(1008,2,0,0))
        self.assertFalse(passes(1008,2,1,1))
    def test_no_evidence_no_pass_even_when_full_duration(self):
        for a,b in ((0,0),(0,1),(1,0)):
            self.assertFalse(passes(DURATION_FRAMES,2,a,b))
    def test_required_restore_and_exact_frames(self):
        for f,r in ((DURATION_FRAMES-1,2),(DURATION_FRAMES,1),(DURATION_FRAMES+1,2)):
            self.assertFalse(passes(f,r,1,1))
        self.assertTrue(passes(DURATION_FRAMES,2,1,1))
