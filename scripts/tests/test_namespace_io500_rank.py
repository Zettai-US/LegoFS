from pathlib import Path
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from run_namespace_io500_rank import rank_command


def fixture(size=1, executable='/opt/bench/io500'):
    return dict(clients=[f'/run/client-{rank}.json' for rank in range(size)],
                cpus=[str(rank+1) for rank in range(size)], memory_node='1',
                preload='/opt/lib/liblegofs_intercept.so', io500=executable, ini='/run/io500.ini')


class RankCommandTests(unittest.TestCase):
    def test_final_program_gets_both_scopes_not_binding_helper(self):
        config = fixture()
        command = rank_command(config, {})
        self.assertEqual(command[:4], ['numactl', '--membind=1', '--physcpubind=1', 'env'])
        self.assertEqual(command[-3:], [config['io500'], config['ini'], '--mode=extended'])
        self.assertIn('LEGOFS_INTERCEPT_EXECUTABLE=/opt/bench/io500', command[4:-3])
        self.assertIn('INTERCEPT_HOOK_CMDLINE_FILTER=io500', command[4:-3])
        self.assertIn('LD_PRELOAD=/opt/lib/liblegofs_intercept.so', command[4:-3])
        self.assertIn('LEGOFS_NAMESPACE_CLIENT_CONFIG=/run/client-0.json', command)

    def test_three_ranks_keep_distinct_lanes_and_cpu_binding(self):
        config = fixture(3, '/opt/bench/renamed-io500')
        for rank in range(3):
            command = rank_command(config, dict(OMPI_COMM_WORLD_RANK=str(rank), OMPI_COMM_WORLD_SIZE='3'))
            self.assertEqual(command[2], f'--physcpubind={rank+1}')
            self.assertIn(f'LEGOFS_NAMESPACE_CLIENT_CONFIG=/run/client-{rank}.json', command)
            self.assertIn('INTERCEPT_HOOK_CMDLINE_FILTER=renamed-io500', command)

    def test_conflicting_inherited_scope_does_not_disable_the_program(self):
        env = dict(INTERCEPT_HOOK_CMDLINE_FILTER='sync', LEGOFS_INTERCEPT_EXECUTABLE='/bin/false',
                   OMPI_COMM_WORLD_RANK='99', OMPI_COMM_WORLD_SIZE='100')
        command = rank_command(fixture(), env)
        self.assertIn('INTERCEPT_HOOK_CMDLINE_FILTER=io500', command)
        self.assertNotIn('INTERCEPT_HOOK_CMDLINE_FILTER=sync', command)
        self.assertEqual(env['INTERCEPT_HOOK_CMDLINE_FILTER'], 'sync')

    def test_filter_uses_invoked_symlink_name_while_exact_scope_resolves(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / 'real-benchmark'
            target.touch()
            alias = Path(directory) / 'alias with spaces'
            alias.symlink_to(target)
            command = rank_command(fixture(executable=str(alias)), {})
            self.assertIn('INTERCEPT_HOOK_CMDLINE_FILTER=alias with spaces', command)
            self.assertIn('LEGOFS_INTERCEPT_EXECUTABLE=' + str(target), command)
            self.assertEqual(command[-3], str(alias))

    def test_invalid_rank_membership_is_still_rejected(self):
        for rank, size in [('-1', '3'), ('3', '3'), ('0', '2')]:
            with self.subTest(rank=rank, size=size), self.assertRaises(ValueError):
                rank_command(fixture(3), dict(OMPI_COMM_WORLD_RANK=rank, OMPI_COMM_WORLD_SIZE=size))

    def test_empty_or_non_file_executable_name_does_not_create_empty_filter(self):
        for name in ('', '/', '.', '..', '/opt/bad\0name'):
            with self.subTest(name=name), self.assertRaises(ValueError):
                rank_command(fixture(executable=name), {})


if __name__ == '__main__':
    unittest.main()
