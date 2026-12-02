# Processamento paralelo de cálculos criptográficos

Este projeto calcula hashes SHA-256 de várias mensagens em paralelo:

- **Modo local:** distribui os lotes entre processos usando `ProcessPoolExecutor`.
- **Modo distribuído:** envia lotes por TCP a workers executados em uma ou mais máquinas.

O projeto usa somente a biblioteca padrão do Python. SHA-256 é uma função de hash (resumo), não uma cifra de criptografia reversível.

## Requisitos

- Python 3.10 ou superior em cada máquina.
- Computadores conectados à mesma rede e com conectividade TCP entre o coordenador e os workers.

## Teste local

No PowerShell, na pasta do projeto:

```powershell
python processamento.py run --mode local --count 100000 --workers 4 --output local.tsv
```

O programa mostra o tempo, a taxa de hashes por segundo e até cinco exemplos. O arquivo TSV contém todos os resultados.

Para executar os testes automatizados:

```powershell
python -m unittest -v
```

## Teste distribuído na mesma máquina

Abra dois terminais e inicie um worker em cada um:

```powershell
python processamento.py worker --bind 127.0.0.1 --port 9001
```

```powershell
python processamento.py worker --bind 127.0.0.1 --port 9002
```

Em um terceiro terminal, inicie o coordenador:

```powershell
python processamento.py run --mode distributed --count 100000 --nodes 127.0.0.1:9001 127.0.0.1:9002 --output distribuido.tsv
```

## Teste entre máquinas diferentes

### Preparação (nos dois computadores)

1. Instale Python 3.10 ou superior, se ainda não estiver instalado.
2. Copie `processamento.py` para uma pasta nos dois computadores.
3. Conecte os computadores à mesma rede Wi-Fi/rede local. Evite redes de convidados, que podem bloquear a comunicação entre dispositivos.

### Iniciar o cálculo

1. Abra um terminal na pasta que contém `processamento.py` em cada computador.
2. No computador worker, inicie o menu:

   **Linux Mint:**

   ```bash
   python3 processamento.py iniciar
   ```

   **Windows (PowerShell ou Prompt de Comando):**

   ```powershell
   python processamento.py iniciar
   ```

   Se `python` não for reconhecido no Windows, tente `py -3 processamento.py iniciar`.

3. Digite `1` para iniciar como **WORKER** e pressione Enter. A janela mostrará o IP do computador. Deixe-a aberta.
4. Se o Firewall do Windows perguntar, permita o Python **em redes privadas**. No Linux Mint, se o firewall UFW estiver ativo, libere a porta TCP `9000` apenas para a rede local (por exemplo, `sudo ufw allow from 192.168.1.0/24 to any port 9000 proto tcp`, substituindo a faixa pelo endereço correto da rede).
5. No outro computador, abra um terminal na pasta do programa e execute o mesmo comando para iniciar o menu. Digite `2` para ser o **COORDENADOR**.
6. Informe o IP mostrado pelo worker.
7. Escolha se o coordenador também calculará sua parte; com um worker, as mensagens são divididas igualmente entre os dois. Depois, escolha a quantidade de mensagens (Enter aceita 1.000.000) e o arquivo de resultados (Enter aceita `resultados.tsv`).
8. Ao terminar, os resultados estarão na pasta do programa do coordenador. Para encerrar o worker, pressione Ctrl+C na janela dele.

Na janela do worker aparecerá uma confirmação quando ele receber um lote e outra quando terminar os cálculos e enviar o resultado ao coordenador.

O menu funciona igual nos dois sistemas; muda apenas o comando para iniciar Python. Lotes grandes são divididos automaticamente em mensagens menores, enviados ao worker em sequência e reunidos pelo coordenador. O programa usa a porta TCP `9000`. Não exponha essa porta diretamente à internet.

### Se aparecer "não foi possível conectar ao worker"

1. Confirme que a janela do worker continua aberta e mostra `Escutando na porta 9000`.
2. Confira se digitou no coordenador o IP do worker exibido pelo próprio programa, sem trocar os computadores.
3. Teste a conexão a partir do coordenador (substitua o IP pelo IP mostrado pelo worker):

   **Windows (PowerShell):**

   ```powershell
   Test-NetConnection 192.168.1.7 -Port 9000
   ```

   O resultado esperado é `TcpTestSucceeded : True`.

   **Linux Mint:**

   ```bash
   python3 -c "import socket; socket.create_connection(('192.168.1.7', 9000), timeout=5); print('Conexão OK')"
   ```

4. Se o teste falhar, permita conexões TCP de entrada na porta `9000` no firewall do computador worker, apenas na rede privada/local. No Windows, permita o Python no perfil de rede privada; no Linux Mint com UFW ativo, libere a porta para a faixa da rede local.
5. Confirme que os dois computadores estão na mesma rede e que ela não é uma rede Wi-Fi de convidados com isolamento de dispositivos.

Para configurar múltiplos workers ou portas diferentes, use os comandos avançados abaixo. O coordenador divide as mensagens entre os workers e reúne os resultados na ordem original. Adicione `--include-coordinator` para também usar o processador do coordenador; cada participante recebe uma parte equilibrada:

```powershell
python processamento.py worker --bind 0.0.0.0 --port 9000
python processamento.py run --mode distributed --count 100000 --nodes 192.168.1.20:9000 192.168.1.21:9000 --output distribuido.tsv
python processamento.py run --mode distributed --count 100000 --include-coordinator --nodes 192.168.1.20:9000 --output distribuido-com-coordenador.tsv
```

O protocolo TCP deste exemplo não usa TLS nem autenticação. Use-o apenas em uma rede confiável e não envie dados sensíveis.
