import json
import unittest
from analyze_execution_benchmark import parse, wait_union_ms


def fixture(path='matched'):
    config={'count':3,'capacity':1,'network_ms':250,'same_token':True,'cold':False,'path':path,'settlement_ms':None}
    def row(intent,stage,ms,elapsed=0):
        return f'intent {intent} execution_boundary: scope={intent} process_epoch_ns=7 stage={stage} monotonic_ns={ms*1000000} elapsed_us={elapsed}'
    return ['execution_bench_begin: '+json.dumps({'case':1,'config':config}),
            row(1,'execution_start',0),row(1,'http_transport_start',10),row(1,'bench_network',260,250000),
            row(1,'submit_return',260),row(1,'execution_commit',265,5000),
            row(2,'execution_start',266),row(2,'http_transport_start',275),
            'execution_bench_end: '+json.dumps({'case':1,'config':config,'submitted':2})]


class BenchmarkTests(unittest.TestCase):
    def test_serial_and_missing_samples_keep_distinct_denominators(self):
        case=parse(fixture())['cases'][0]
        self.assertEqual(case['ledger']['submitted'],2)
        self.assertEqual(case['serial_pairs'],1)
        self.assertEqual(case['serial_under_300'],1)
        self.assertEqual(case['missing_pairs'],1)
        self.assertEqual(case['serial_local']['max_ms'],25)
        self.assertIsNone(case['pairs'][1]['serial_under_300ms'])

    def test_boundary_fields_can_end_with_the_stage(self):
        lines = fixture()
        reordered = []
        for line in lines:
            if ' execution_boundary: ' in line:
                prefix, fields = line.split(' execution_boundary: ')
                words = sorted(fields.split(), key=lambda word: word.startswith('stage='))
                line = prefix + ' execution_boundary: ' + ' '.join(words)
            reordered.append(line)
        self.assertEqual(parse(reordered), parse(lines))

    def test_unknown_path_cannot_count_as_a_serial_pass(self):
        case=parse(fixture('unknown'))['cases'][0]
        self.assertEqual(case['serial_pairs'],0)
        self.assertEqual(case['serial_under_300'],0)

    def test_overlap_is_separate(self):
        lines=[line.replace('monotonic_ns=275000000','monotonic_ns=100000000') for line in fixture()]
        case=parse(lines)['cases'][0]
        self.assertEqual(case['serial_pairs'],0)
        self.assertEqual(case['overlap_or_incomplete_pairs'],1)

    def test_missing_commit_is_not_local_zero(self):
        case=parse([s for s in fixture() if 'stage=execution_commit' not in s])['cases'][0]
        self.assertEqual(case['serial_local']['n'],0)
        self.assertIsNone(case['pairs'][0]['local_under_30ms'])

    def test_truncated_run_is_not_a_complete_report(self):
        with self.assertRaises(ValueError): parse(fixture()[:-1])

    def test_parallel_waits_are_counted_once_and_clipped(self):
        records=[{'stage':'bench_metadata','monotonic_ns':'100000000','elapsed_us':'100000'},
                 {'stage':'bench_network','monotonic_ns':'150000000','elapsed_us':'100000'}]
        self.assertEqual(wait_union_ms(records,25000000,125000000),100)

    def test_configs_are_not_pooled(self):
        lines=fixture()
        other=[s.replace('"case": 1','"case": 2').replace('"cold": false','"cold": true') for s in fixture()]
        cases=parse(lines+other)['cases']
        self.assertEqual(len(cases),2)
        self.assertNotEqual(cases[0]['config']['cold'],cases[1]['config']['cold'])


if __name__=='__main__': unittest.main()
