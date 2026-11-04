import unittest
from analyze_execution_pair import analyze


def row(scope, stage, ms, epoch=7):
    stamp = "unavailable" if ms is None else str(ms * 1000000)
    return f"intent 900 execution_boundary: scope={scope} process_epoch_ns={epoch} stage={stage} monotonic_ns={stamp}"


class PairTests(unittest.TestCase):
    def fixture(self):
        return [row(1,"execution_start",0),row(1,"http_transport_start",10),
                row(1,"submit_return",250),row(1,"execution_commit",255),
                row(2,"execution_start",256),row(2,"http_transport_start",270)]

    def test_measures_serial_budget_and_local_gap(self):
        result=analyze(self.fixture(),1,2)
        self.assertEqual(result["first_start_to_second_transport_ms"],270)
        self.assertEqual(result["reply_to_commit_ms"],5)
        self.assertEqual(result["commit_to_second_transport_ms"],15)
        self.assertTrue(result["serial_under_300ms"])

    def test_unknown_result_is_not_a_latency_pass(self):
        lines = [r.replace("execution_commit", "uncertain_commit") for r in self.fixture()]
        self.assertIsNone(analyze(lines, 1, 2)["serial_under_300ms"])

    def test_missing_commit_is_not_zero_or_a_pass(self):
        result=analyze([r for r in self.fixture() if 'execution_commit' not in r],1,2)
        self.assertIsNone(result["reply_to_commit_ms"])
        self.assertIsNone(result["serial_under_300ms"])

    def test_overlap_does_not_pass_serial_requirement(self):
        lines=self.fixture()[:-1]+[row(2,"http_transport_start",100)]
        result=analyze(lines,1,2)
        self.assertIsNone(result["serial_under_300ms"])
        self.assertEqual(result["path"],"overlap_or_incomplete")

    def test_restart_cannot_be_joined(self):
        lines=self.fixture()[:-1]+[row(2,"http_transport_start",270,epoch=8)]
        self.assertEqual(analyze(lines,1,2)["status"],"unavailable")

    def test_selects_fallback_attempt_explicitly(self):
        lines=self.fixture()+[row(1,"http_transport_start",275)]
        result=analyze(lines,1,1,second_submit=2)
        self.assertEqual(result["first_start_to_second_transport_ms"],275)
        self.assertTrue(result["serial_under_300ms"])

    def test_exactly_300ms_is_not_under_budget(self):
        lines=self.fixture()[:-1]+[row(2,"http_transport_start",300)]
        self.assertFalse(analyze(lines,1,2)["serial_under_300ms"])


if __name__ == '__main__':
    unittest.main()
