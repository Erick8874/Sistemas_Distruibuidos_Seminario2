import hashlib
import io
import threading
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from processamento import (
    WorkerHandler,
    WorkerServer,
    build_parser,
    calculate_distributed,
    calculate_distributed_with_coordinator,
    calculate_locally,
    generate_messages,
    hash_messages,
    request_hashes,
    run_calculation,
    split_evenly,
    start_interactive,
)


class ProcessingTests(unittest.TestCase):
    def test_hash_matches_sha256_standard(self):
        self.assertEqual(
            hash_messages(["abc"]),
            [hashlib.sha256(b"abc").hexdigest()],
        )

    def test_split_evenly_preserves_all_items(self):
        items = ["a", "b", "c", "d", "e"]
        batches = split_evenly(items, 3)
        self.assertEqual(batches, [["a", "b"], ["c", "d"], ["e"]])
        self.assertEqual([item for batch in batches for item in batch], items)

    def test_local_processes_match_sequential_hashes(self):
        messages = generate_messages(12)
        self.assertEqual(
            calculate_locally(messages, workers=2),
            hash_messages(messages),
        )

    def test_distributed_workers_match_sequential_hashes(self):
        server = WorkerServer(("127.0.0.1", 0), WorkerHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            messages = generate_messages(12)
            endpoint = server.server_address
            worker_output = io.StringIO()
            with redirect_stdout(worker_output):
                self.assertEqual(
                    calculate_distributed(messages, [endpoint]),
                    hash_messages(messages),
                )
            self.assertIn("Recebido lote de 12 mensagem(ns)", worker_output.getvalue())
            self.assertIn("Lote concluído: 12 hash(es)", worker_output.getvalue())
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_distributed_coordinator_calculates_half_alongside_one_worker(self):
        server = WorkerServer(("127.0.0.1", 0), WorkerHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            messages = generate_messages(12)
            endpoint = server.server_address
            worker_output = io.StringIO()
            with redirect_stdout(worker_output):
                hashes = calculate_distributed_with_coordinator(
                    messages,
                    [endpoint],
                    local_workers=1,
                )

            self.assertEqual(hashes, hash_messages(messages))
            self.assertIn("Recebido lote de 6 mensagem(ns)", worker_output.getvalue())
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_distributed_splits_batches_to_fit_protocol_limits(self):
        server = WorkerServer(("127.0.0.1", 0), WorkerHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            messages = generate_messages(12)
            endpoint = server.server_address
            worker_output = io.StringIO()
            with (
                patch("processamento.MAX_REQUEST_BYTES", 100),
                redirect_stdout(worker_output),
            ):
                self.assertEqual(
                    calculate_distributed(messages, [endpoint]),
                    hash_messages(messages),
                )
            received_counts = [
                int(line.split("Recebido lote de ")[1].split(" mensagem(ns)")[0])
                for line in worker_output.getvalue().splitlines()
                if "Recebido lote de " in line
            ]
            self.assertGreater(len(received_counts), 1)
            self.assertEqual(sum(received_counts), len(messages))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_distributed_splits_large_responses_and_preserves_order(self):
        server = WorkerServer(("127.0.0.1", 0), WorkerHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            messages = generate_messages(12)
            endpoint = server.server_address
            worker_output = io.StringIO()
            with (
                patch("processamento.MAX_RESPONSE_BYTES", 160),
                redirect_stdout(worker_output),
            ):
                hashes = calculate_distributed(messages, [endpoint])

            self.assertEqual(hashes, hash_messages(messages))
            self.assertIn("Recebido lote de 1 mensagem(ns)", worker_output.getvalue())
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_interactive_worker_starts_with_default_port(self):
        with (
            patch("builtins.input", side_effect=["1", ""]),
            patch("processamento.run_worker") as run_worker,
        ):
            start_interactive()
        run_worker.assert_called_once_with("0.0.0.0", 9000)

    def test_interactive_coordinator_uses_worker_ip_and_defaults(self):
        with (
            patch("builtins.input", side_effect=["2", "192.168.1.20", "n", "", ""]),
            patch("processamento.run_calculation") as run_calculation,
        ):
            start_interactive()
        args = run_calculation.call_args.args[0]
        self.assertEqual(args.mode, "distributed")
        self.assertEqual(args.nodes, ["192.168.1.20:9000"])
        self.assertEqual(args.count, 1000000)
        self.assertEqual(args.output, "resultados.tsv")
        self.assertFalse(args.include_coordinator)

    def test_interactive_coordinator_can_calculate_locally(self):
        with (
            patch("builtins.input", side_effect=["2", "192.168.1.20", "s", "", ""]),
            patch("processamento.run_calculation") as run_calculation,
        ):
            start_interactive()

        args = run_calculation.call_args.args[0]
        self.assertTrue(args.include_coordinator)

    def test_distributed_cli_option_uses_coordinator_processes(self):
        args = build_parser().parse_args(
            [
                "run",
                "--mode",
                "distributed",
                "--count",
                "12",
                "--workers",
                "2",
                "--nodes",
                "127.0.0.1:9001",
                "--include-coordinator",
            ]
        )
        messages = generate_messages(args.count)
        output = io.StringIO()
        with (
            patch(
                "processamento.calculate_distributed_with_coordinator",
                return_value=hash_messages(messages),
            ) as calculate,
            redirect_stdout(output),
        ):
            run_calculation(args)

        calculate.assert_called_once_with(
            messages,
            [("127.0.0.1", 9001)],
            local_workers=2,
        )
        self.assertIn("coordenador + 1 worker(s) remoto(s)", output.getvalue())

    def test_worker_timeout_explains_common_network_checks(self):
        with patch("processamento.socket.create_connection", side_effect=TimeoutError):
            with self.assertRaises(ConnectionError) as error:
                request_hashes(("192.168.1.7", 9000), ["teste"])

        message = str(error.exception)
        self.assertIn("a tentativa expirou sem resposta", message)
        self.assertIn("worker está aberto", message)
        self.assertIn("Test-NetConnection 192.168.1.7 -Port 9000", message)


if __name__ == "__main__":
    unittest.main()
