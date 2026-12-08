import unittest
from phase_memory import summarize_phase, small_geometry

class PhaseMemoryTests(unittest.TestCase):
    def test_missing_is_not_zero(self):
        self.assertEqual(summarize_phase({})["status"],"phase_observation_missing")
        self.assertEqual(summarize_phase({"phase_memory":{"denoise":{"missing_footprint_samples":1,"samples":3},"vae":{}}})["status"],"incomplete_observation")

    def test_geometry_preserves_ratio(self):
        self.assertEqual(small_geometry(1664,2432),(416,608))
        self.assertEqual(small_geometry(1024,1024),(512,512))
        with self.assertRaises(ValueError):
            small_geometry(1000,1001)

    def test_boundary_drop_does_not_authorize_release(self):
        def point(footprint,metal,peak):
            return {"current_footprint_bytes":footprint,"metal_allocated_bytes":metal,"peak_footprint_bytes":peak}
        def phase(start,end,foot,metal):
            return {"samples":4,"missing_footprint_samples":0,"start":start,"end":end,
                    "max_sampled_footprint_bytes":foot,"max_sampled_metal_bytes":metal}
        d=phase(point(20,10,20),point(60,40,100),100,90)
        v=phase(point(10,5,100),point(15,8,120),110,80)
        r=summarize_phase({"phase_memory":{"denoise":d,"vae":v},"peak_footprint_bytes":125,"encode_start_memory":point(9,0,120)})
        self.assertEqual(r["boundary_footprint_drop_bytes"],50)
        self.assertEqual(r["vae_lifetime_peak_growth_bytes"],20)
        self.assertEqual(r["post_vae_lifetime_peak_growth_bytes"],5)
        self.assertEqual(r["encode_boundary_footprint_drop_bytes"],6)
        self.assertFalse(r["reservation_eligible"])
