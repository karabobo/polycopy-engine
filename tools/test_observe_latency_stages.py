import importlib.util
import pathlib
import unittest

path = pathlib.Path(__file__).with_name("observe_latency_stages.py")
spec = importlib.util.spec_from_file_location("observe_stages", path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def line(message, invocation="synthetic"):
    return {"MESSAGE": message, "_SYSTEMD_INVOCATION_ID": invocation}


class ObserveStagesTests(unittest.TestCase):
    def test_empty_does_not_invent_timings(self):
        result = module.aggregate([])
        self.assertEqual(result["instrumented_first_executions"], 0)
        self.assertIsNone(result["latest_instrumented_case"])

    def test_interleaving_keeps_each_intents_stages_and_excludes_identifiers(self):
        records = [
            line("intent 901 timing: side=BUY submit_attempts=1 submit_rtt_first=1200 total=1220"),
            line("intent 902 timing: side=BUY submit_attempts=2 submit_rtt_first=270 total=1000"),
            line("intent 901 venue_timing: operation=sdk_submit elapsed_us=1200000 http_headers_us=270000 resolve_queries=3 resolve_us=930000"),
            line("intent 902 stage_timing: stage=fallback_market elapsed_us=220000 count=1"),
            line("intent 902 venue_timing: operation=sdk_submit elapsed_us=270000 http_headers_us=265000"),
            line("intent 902 venue_timing: operation=sdk_submit elapsed_us=275000 http_headers_us=271000"),
        ]
        result = module.aggregate(records)
        self.assertEqual(result["instrumented_first_executions"], 2)
        self.assertEqual(result["tail_cases"][0]["sdk_calls"][0]["resolve_us"], 930000)
        self.assertEqual(result["multiple_submit_cases"][0]["stages_us"], {"fallback_market": 220000})
        self.assertEqual(len(result["multiple_submit_cases"][0]["sdk_calls"]), 2)
        self.assertNotIn("901", str(result))
        self.assertNotIn("902", str(result))

    def test_retry_does_not_replace_first_execution_or_append_its_measurements(self):
        records = [
            line("intent 901 timing: side=BUY submit_attempts=1 submit_rtt_first=270 total=300"),
            line("intent 901 venue_timing: operation=sdk_submit elapsed_us=270000"),
            line("intent 901 timing: side=BUY submit_attempts=1 submit_rtt_first=2000 total=2001"),
            line("intent 901 venue_timing: operation=sdk_submit elapsed_us=2000000"),
        ]
        result = module.aggregate(records)
        self.assertEqual(result["instrumented_first_executions"], 1)
        self.assertEqual(result["tail_cases"], [])
        self.assertEqual(len(result["latest_instrumented_case"]["sdk_calls"]), 1)

    def test_initial_cache_deferral_does_not_hide_a_later_first_submission(self):
        result = module.aggregate([
            line("intent 901 timing: side=BUY submit_attempts=0 total=2"),
            line("intent 901 timing: side=BUY submit_attempts=1 submit_rtt_first=1200 total=1220"),
            line("intent 901 venue_timing: operation=sdk_submit elapsed_us=1200000"),
        ])
        self.assertEqual(result["instrumented_first_executions"], 1)
        self.assertEqual(len(result["tail_cases"]), 1)

    def test_missing_http_phase_is_not_reported_as_zero(self):
        result = module.aggregate([
            line("intent 901 timing: side=BUY submit_attempts=1 submit_rtt_first=1200 total=1220"),
            line("intent 901 venue_timing: operation=sdk_submit elapsed_us=1200000"),
        ])
        self.assertNotIn("http_headers_us", result["tail_cases"][0]["sdk_calls"][0])


if __name__ == "__main__":
    unittest.main()
