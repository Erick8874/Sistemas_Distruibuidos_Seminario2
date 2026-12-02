"""Parallel SHA-256 calculations locally or across machines over TCP."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import socket
import socketserver
import sys
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path
from typing import Sequence

MAX_REQUEST_BYTES = 8 * 1024 * 1024
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
DEFAULT_PORT = 9000
CONNECT_TIMEOUT_SECONDS = 5


def generate_messages(count: int) -> list[str]:
    return [f"mensagem-{index:08d}" for index in range(count)]


def hash_messages(messages: Sequence[str]) -> list[str]:
    return [
        hashlib.sha256(message.encode("utf-8")).hexdigest()
        for message in messages
    ]


def split_evenly(items: Sequence[str], parts: int) -> list[list[str]]:
    if parts < 1:
        raise ValueError("A quantidade de partes precisa ser maior que zero.")

    quotient, remainder = divmod(len(items), parts)
    result = []
    start = 0
    for index in range(parts):
        size = quotient + (1 if index < remainder else 0)
        result.append(list(items[start : start + size]))
        start += size
    return result


def calculate_locally(messages: Sequence[str], workers: int) -> list[str]:
    if workers < 1:
        raise ValueError("A quantidade de processos precisa ser maior que zero.")
    if not messages:
        return []

    batches = split_evenly(messages, min(workers, len(messages)))
    with ProcessPoolExecutor(max_workers=len(batches)) as executor:
        results = executor.map(hash_messages, batches)
        return [digest for batch in results for digest in batch]


def parse_endpoint(endpoint: str) -> tuple[str, int]:
    host, separator, port_text = endpoint.rpartition(":")
    if not separator or not host:
        raise argparse.ArgumentTypeError(
            f"Endereço inválido '{endpoint}'. Use IP:PORTA, por exemplo 192.168.1.20:9000."
        )
    try:
        port = int(port_text)
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"Porta inválida em '{endpoint}': {port_text}"
        ) from error
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError(f"Porta fora do intervalo em '{endpoint}'.")
    return host, port


def request_hashes(endpoint: tuple[str, int], messages: Sequence[str]) -> list[str]:
    request = json.dumps(
        {"operation": "sha256", "messages": messages},
        ensure_ascii=False,
    ).encode("utf-8")
    if len(request) + 1 > MAX_REQUEST_BYTES:
        raise ValueError(
            f"Lote para {endpoint[0]}:{endpoint[1]} excede "
            f"{MAX_REQUEST_BYTES} bytes."
        )

    try:
        with socket.create_connection(
            endpoint, timeout=CONNECT_TIMEOUT_SECONDS
        ) as connection:
            connection.settimeout(30)
            connection.sendall(request + b"\n")
            with connection.makefile("rb") as response_stream:
                response_line = response_stream.readline(MAX_RESPONSE_BYTES + 1)
    except OSError as error:
        if isinstance(error, TimeoutError):
            reason = "a tentativa expirou sem resposta"
        elif isinstance(error, ConnectionRefusedError):
            reason = "a porta recusou a conexão"
        else:
            reason = str(error)
        raise ConnectionError(
            f"Não foi possível conectar ao worker {endpoint[0]}:{endpoint[1]}: "
            f"{reason}.\n"
            "Verifique se:\n"
            "  1. O worker está aberto e mostra 'Escutando na porta 9000'.\n"
            "  2. O IP informado é o IP do computador worker, na mesma rede local.\n"
            "  3. O firewall do worker permite conexões TCP de entrada na porta 9000 "
            "em rede privada.\n"
            "No Windows, teste no PowerShell: "
            f"Test-NetConnection {endpoint[0]} -Port {endpoint[1]} "
            "(TcpTestSucceeded deve ser True)."
        ) from error

    if not response_line:
        raise ConnectionError(f"O worker {endpoint[0]}:{endpoint[1]} encerrou a conexão sem resposta.")
    if len(response_line) > MAX_RESPONSE_BYTES:
        raise ValueError(f"Resposta excessivamente grande de {endpoint[0]}:{endpoint[1]}.")

    try:
        response = json.loads(response_line.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(
            f"Resposta inválida recebida de {endpoint[0]}:{endpoint[1]}."
        ) from error

    if not isinstance(response, dict) or response.get("ok") is not True:
        detail = response.get("error", "erro não especificado") if isinstance(response, dict) else "formato inválido"
        raise RuntimeError(f"Worker {endpoint[0]}:{endpoint[1]}: {detail}")

    hashes = response.get("hashes")
    if (
        not isinstance(hashes, list)
        or len(hashes) != len(messages)
        or not all(isinstance(digest, str) for digest in hashes)
    ):
        raise ValueError(f"Resposta incompleta ou inválida de {endpoint[0]}:{endpoint[1]}.")
    return hashes


def split_request_batches(messages: Sequence[str]) -> list[list[str]]:
    batches = []
    pending = [list(messages)]
    empty_response_size = len(
        json.dumps({"ok": True, "hashes": []}).encode("utf-8")
    ) + 1
    hash_size = len(json.dumps("0" * 64).encode("utf-8"))
    while pending:
        batch = pending.pop()
        request = json.dumps(
            {"operation": "sha256", "messages": batch},
            ensure_ascii=False,
        ).encode("utf-8")
        response_size = (
            empty_response_size
            + len(batch) * hash_size
            + max(0, len(batch) - 1) * len(b", ")
        )
        if (
            len(request) + 1 <= MAX_REQUEST_BYTES
            and response_size <= MAX_RESPONSE_BYTES
        ):
            batches.append(batch)
            continue
        if len(batch) == 1:
            raise ValueError(
                "Uma mensagem excede o limite de tamanho do protocolo TCP."
            )
        middle = len(batch) // 2
        pending.append(batch[middle:])
        pending.append(batch[:middle])
    return batches


def process_worker_batches(
    endpoint: tuple[str, int],
    batches: Sequence[Sequence[str]],
) -> list[str]:
    hashes = []
    for batch in batches:
        hashes.extend(request_hashes(endpoint, batch))
    return hashes


def _calculate_distributed(
    messages: Sequence[str],
    endpoints: Sequence[tuple[str, int]],
    include_coordinator: bool,
    local_workers: int | None,
) -> list[str]:
    if not endpoints:
        raise ValueError("Informe pelo menos um worker com --nodes.")
    if not messages:
        return []

    participant_count = min(
        len(endpoints) + int(include_coordinator),
        len(messages),
    )
    participant_batches = split_evenly(messages, participant_count)
    if include_coordinator:
        local_messages = participant_batches[0]
        remote_batches = participant_batches[1:]
        worker_endpoints = endpoints[: participant_count - 1]
    else:
        local_messages = []
        remote_batches = participant_batches
        worker_endpoints = endpoints[:participant_count]

    worker_batches = [
        (endpoint, split_request_batches(batch))
        for endpoint, batch in zip(worker_endpoints, remote_batches)
    ]
    with ThreadPoolExecutor(max_workers=participant_count) as executor:
        futures = []
        if include_coordinator:
            workers = (
                local_workers
                if local_workers is not None
                else os.cpu_count() or 1
            )
            futures.append(
                executor.submit(calculate_locally, local_messages, workers)
            )
        futures.extend(
            executor.submit(process_worker_batches, endpoint, batches)
            for endpoint, batches in worker_batches
        )
        return [digest for future in futures for digest in future.result()]


def calculate_distributed(
    messages: Sequence[str],
    endpoints: Sequence[tuple[str, int]],
) -> list[str]:
    return _calculate_distributed(messages, endpoints, False, None)


def calculate_distributed_with_coordinator(
    messages: Sequence[str],
    endpoints: Sequence[tuple[str, int]],
    local_workers: int,
) -> list[str]:
    return _calculate_distributed(messages, endpoints, True, local_workers)


class WorkerHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        request_line = self.rfile.readline(MAX_REQUEST_BYTES + 1)
        if not request_line:
            return
        if len(request_line) > MAX_REQUEST_BYTES:
            self._send_error("Requisição excede o limite de tamanho.")
            return

        try:
            request = json.loads(request_line.decode("utf-8"))
            if not isinstance(request, dict) or request.get("operation") != "sha256":
                raise ValueError("Operação inválida. A operação aceita é 'sha256'.")
            messages = request.get("messages")
            if not isinstance(messages, list) or not all(
                isinstance(message, str) for message in messages
            ):
                raise ValueError("'messages' deve ser uma lista de textos.")
            started_at = time.perf_counter()
            print(
                f"Recebido lote de {len(messages)} mensagem(ns) "
                f"do coordenador {self.client_address[0]}.",
                flush=True,
            )
            response = {"ok": True, "hashes": hash_messages(messages)}
            encoded_response = json.dumps(response).encode("utf-8") + b"\n"
            if len(encoded_response) > MAX_RESPONSE_BYTES:
                self._send_error("Resposta excede o limite de tamanho.")
                return
            self.wfile.write(encoded_response)
            elapsed = time.perf_counter() - started_at
            print(
                f"Lote concluído: {len(messages)} hash(es) calculado(s) "
                f"em {elapsed:.3f} s. Resultado enviado ao coordenador.",
                flush=True,
            )
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
            print(f"Solicitação inválida: {error}", flush=True)
            self._send_error(str(error))

    def _send_error(self, message: str) -> None:
        response = json.dumps({"ok": False, "error": message}).encode("utf-8") + b"\n"
        self.wfile.write(response)


class WorkerServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


def run_worker(host: str, port: int) -> None:
    with WorkerServer((host, port), WorkerHandler) as server:
        if host == "0.0.0.0":
            addresses = local_ipv4_addresses()
            print("Worker SHA-256 iniciado.")
            if addresses:
                print("IP(s) deste computador: " + ", ".join(addresses))
                print(f"No coordenador, informe um desses IPs com a porta {port}.")
            else:
                print("Não consegui detectar o IP. Consulte 'ipconfig' neste computador.")
            print("Mantenha esta janela aberta enquanto o coordenador executa o cálculo.")
        print(f"Escutando na porta {port}. Pressione Ctrl+C para parar.")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("\nWorker encerrado.")


def local_ipv4_addresses() -> list[str]:
    addresses = {
        result[4][0]
        for result in socket.getaddrinfo(
            socket.gethostname(), None, socket.AF_INET, socket.SOCK_STREAM
        )
        if not result[4][0].startswith("127.")
    }
    return sorted(addresses)


def prompt_positive_int(prompt: str, default: int) -> int:
    while True:
        value = input(f"{prompt} [{default}]: ").strip()
        if not value:
            return default
        try:
            return positive_int(value)
        except argparse.ArgumentTypeError as error:
            print(error)


def prompt_yes_no(prompt: str, default: bool = False) -> bool:
    while True:
        value = input(f"{prompt} [{'S/n' if default else 's/N'}]: ").strip().lower()
        if not value:
            return default
        if value in {"s", "sim"}:
            return True
        if value in {"n", "não", "nao"}:
            return False
        print("Digite 's' para sim ou 'n' para não.")


def start_interactive() -> None:
    print("\n=== SHA-256 entre dois computadores ===")
    print("1 - Este computador será o WORKER (recebe os cálculos)")
    print("2 - Este computador será o COORDENADOR (envia os cálculos)")
    while True:
        role = input("Escolha 1 ou 2: ").strip()
        if role in {"1", "2"}:
            break
        print("Digite 1 ou 2.")

    if role == "1":
        print("\nInicie o worker primeiro. Depois, informe o IP exibido ao computador coordenador.")
        print("Se o Firewall do Windows perguntar, permita o Python na rede privada.")
        input("Pressione Enter para iniciar o worker...")
        run_worker("0.0.0.0", DEFAULT_PORT)
        return

    while True:
        worker_ip = input(f"IP do computador worker (porta {DEFAULT_PORT}): ").strip()
        if worker_ip:
            try:
                parse_endpoint(f"{worker_ip}:{DEFAULT_PORT}")
                break
            except argparse.ArgumentTypeError as error:
                print(error)
        else:
            print("Informe o IP mostrado na janela do worker.")

    include_coordinator = prompt_yes_no(
        "O coordenador também deve calcular sua parte?"
    )
    count = prompt_positive_int("Quantidade de mensagens SHA-256", 1000000)
    output = input("Arquivo de resultados [resultados.tsv]: ").strip()
    if not output:
        output = "resultados.tsv"

    print("\nConectando ao worker. Mantenha a janela do worker aberta...")
    run_calculation(
        argparse.Namespace(
            mode="distributed",
            count=count,
            workers=1,
            nodes=[f"{worker_ip}:{DEFAULT_PORT}"],
            output=output,
            include_coordinator=include_coordinator,
        )
    )


def write_results(path: str, messages: Sequence[str], hashes: Sequence[str]) -> None:
    with Path(path).open("w", encoding="utf-8", newline="\n") as output:
        for index, (message, digest) in enumerate(zip(messages, hashes)):
            output.write(f"{index}\t{message}\t{digest}\n")


def run_calculation(args: argparse.Namespace) -> None:
    messages = generate_messages(args.count)
    started_at = time.perf_counter()

    if args.mode == "local":
        hashes = calculate_locally(messages, args.workers)
        worker_description = f"{min(args.workers, args.count)} processo(s)"
    else:
        endpoints = [parse_endpoint(value) for value in args.nodes]
        include_coordinator = args.include_coordinator
        if include_coordinator:
            hashes = calculate_distributed_with_coordinator(
                messages,
                endpoints,
                local_workers=args.workers,
            )
        else:
            hashes = calculate_distributed(messages, endpoints)
        worker_count = min(
            len(endpoints),
            max(0, args.count - int(include_coordinator)),
        )
        worker_description = (
            f"coordenador + {worker_count} worker(s) remoto(s)"
            if include_coordinator
            else f"{worker_count} worker(s) remoto(s)"
        )

    elapsed = time.perf_counter() - started_at
    if len(hashes) != len(messages):
        raise RuntimeError("A quantidade de hashes calculada não corresponde à entrada.")
    if args.output:
        write_results(args.output, messages, hashes)

    throughput = len(hashes) / elapsed if elapsed else math.inf
    print(f"Modo: {args.mode}")
    print(f"Mensagens processadas: {len(hashes)}")
    print(f"Paralelismo: {worker_description}")
    print(f"Tempo: {elapsed:.3f} s")
    print(f"Taxa: {throughput:.2f} hashes/s")
    if args.output:
        print(f"Resultados gravados em: {args.output}")
    for index, (message, digest) in enumerate(zip(messages, hashes)):
        if index == 5:
            break
        print(f"{message} -> {digest}")


def positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("Informe um número inteiro.") from error
    if number < 1:
        raise argparse.ArgumentTypeError("O valor precisa ser maior que zero.")
    return number


def nonnegative_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("Informe um número inteiro.") from error
    if number < 0:
        raise argparse.ArgumentTypeError("O valor não pode ser negativo.")
    return number


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Calcula hashes SHA-256 em paralelo localmente ou via rede."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    interactive_parser = subparsers.add_parser(
        "iniciar",
        help="Abre um menu simples para conectar dois computadores.",
    )
    interactive_parser.set_defaults(func=lambda args: start_interactive())

    run_parser = subparsers.add_parser("run", help="Executa um lote de cálculos.")
    run_parser.add_argument(
        "--mode",
        choices=("local", "distributed"),
        default="local",
        help="Execução local com processos ou distribuída entre workers via TCP.",
    )
    run_parser.add_argument(
        "--count",
        type=nonnegative_int,
        default=1000000,
        help="Quantidade de mensagens para calcular (padrão: 1000000).",
    )
    run_parser.add_argument(
        "--workers",
        type=positive_int,
        default=os.cpu_count() or 1,
        help=(
            "Processos locais (padrão: CPUs); no modo distribuído, usados "
            "pelo coordenador."
        ),
    )
    run_parser.add_argument(
        "--nodes",
        nargs="+",
        default=[],
        metavar="IP:PORTA",
        help="Endereços dos workers no modo distribuído.",
    )
    run_parser.add_argument(
        "--include-coordinator",
        action="store_true",
        help="Também calcula uma parte localmente no modo distribuído.",
    )
    run_parser.add_argument(
        "--output",
        metavar="ARQUIVO",
        help="Grava todos os resultados em TSV: índice, mensagem e hash.",
    )
    run_parser.set_defaults(func=run_calculation)

    worker_parser = subparsers.add_parser("worker", help="Inicia um worker TCP.")
    worker_parser.add_argument(
        "--bind",
        default="0.0.0.0",
        help="Interface de rede para escutar (padrão: 0.0.0.0).",
    )
    worker_parser.add_argument(
        "--port",
        type=positive_int,
        default=DEFAULT_PORT,
        help=f"Porta TCP do worker (padrão: {DEFAULT_PORT}).",
    )
    worker_parser.set_defaults(func=lambda args: run_worker(args.bind, args.port))
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    if args.command == "worker" and args.port > 65535:
        parser.error("A porta precisa estar entre 1 e 65535.")
    if args.command == "run":
        if args.include_coordinator and args.mode != "distributed":
            parser.error("--include-coordinator só pode ser usado no modo distribuído.")
        for endpoint in args.nodes:
            try:
                parse_endpoint(endpoint)
            except argparse.ArgumentTypeError as error:
                parser.error(str(error))
        if args.mode == "distributed" and not args.nodes:
            parser.error("No modo distribuído, informe ao menos um --nodes IP:PORTA.")
    try:
        args.func(args)
    except ConnectionError as error:
        print(f"\nERRO DE CONEXÃO\n{error}", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
