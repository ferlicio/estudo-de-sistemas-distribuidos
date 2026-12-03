# Distributed Weather Analytics (DWA)

Projeto acadêmico de Sistemas Distribuídos: o coordenador coleta dados meteorológicos, divide em tarefas por cidade e mês, entrega os dados brutos aos workers via HTTP e consolida os resultados. Cada worker calcula estatísticas de uma tarefa em seu próprio processo/computador. Nenhuma biblioteca externa, banco ou Docker é necessário. Python 3.9+ e navegador são suficientes.

## Execução em Windows

1. Baixe o repositório (Code > Download ZIP) e extraia nos computadores. Instale Python 3.9+ se ainda não estiver instalado.
2. No computador principal, abra `INICIAR_COORDENADOR.bat`. Ele inicia o coordenador, um worker local e abre http://localhost:8000 automaticamente.
3. Para adicionar workers no computador principal, clique em **Iniciar worker local** no painel (até seis processos locais). No Windows, cada worker iniciado pelo coordenador, inclusive o primeiro, abre uma janela de terminal própria, com nome, PID, tarefas recebidas, estatísticas calculadas e confirmação de envio. Nos demais computadores, abra `INICIAR_WORKER.bat`. Digite o IPv4 do coordenador (obtido com `ipconfig`) e um nome exclusivo por worker. Para o próprio computador, deixe o IP em branco.
4. No painel, confira os workers online e clique em **Consultar Open-Meteo**. Se não houver internet, clique em **Demonstração offline**, que usa dados sintéticos explicitamente identificados. A opção de cadência visual (ligada por padrão no modo offline) espera 0,65 s por tarefa para facilitar a apresentação; desmarque para medir o tempo sem essa espera. O painel mostra a arquitetura, as 72 tarefas e os IPs candidatos para novos workers. Ao encerrar normalmente o coordenador (Ctrl+C), todos os workers locais iniciados por ele também são encerrados. Os botões de controle de processos só funcionam no navegador local em http://localhost:8000.

Computadores físicos devem estar na mesma rede e conseguir acessar a porta TCP 8000 do coordenador. Se o Windows perguntar, autorize Python em uma rede privada confiável. Em redes de faculdade, o isolamento entre dispositivos pode impedir a conexão; ensaie antes ou use uma rede privada/hotspot que permita comunicação. Não exponha este servidor na internet.

## Execução por terminal (qualquer SO)

```sh
python dwa.py server --open-browser --local-worker
python dwa.py worker http://localhost:8000 --name Notebook-1
python dwa.py worker http://192.168.1.10:8000 --name Notebook-2
```

Execute cada comando em terminal/computador separado. A abertura automática de uma janela de console por worker é específica do Windows; em outros sistemas, os workers iniciados pelo painel escrevem no terminal do coordenador. Workers locais gerenciados também encerram após perda prolongada da comunicação com o coordenador (15 s ou mais). Substitua o IP pelo IPv4 real. Se necessário, use `python3` ou `py -3`. Para duas instâncias no mesmo PC, use `localhost` e nomes diferentes. Isso comprova processos separados, não máquinas físicas diferentes.

## Demonstração de falha (opcional)

Pelo painel: abra o inicializador, adicione dois workers locais, execute a demonstração offline com cadência visual e feche a janela de terminal de um worker enquanto ele estiver processando (ou clique em **Encerrar último worker local**). Se ele tinha uma tarefa atribuída, ela será recuperada após a expiração da concessão (8 s) e executada por outro worker. O botão não falsifica tarefas nem resultados.

Para uma falha garantida, use o procedimento por terminal abaixo.

Para esta demonstração, inicie o coordenador manualmente com `python dwa.py server --open-browser` (sem `--local-worker` e sem outros workers normais), e em outro terminal:

```sh
python dwa.py worker http://localhost:8000 --name Falha --fail-once
```

Clique em Demonstração offline. Esse worker recebe uma tarefa e encerra antes de entregar o resultado. Aguarde a mensagem de falha no terminal e inicie um worker normal (ou dois). Após aproximadamente 8 segundos da atribuição, a tarefa volta à fila. O painel registra a recuperação e o processamento termina. Desmarque a cadência visual se quiser executar sem atraso didático. O tempo da demonstração com cadência não é um benchmark.

## Como explicar

- Entrada: Open-Meteo Historical Weather API (temperatura horária e precipitação), seis cidades, ano de 2024. Cada cidade tem 12 tarefas, totalizando 72.
- Coordenador: coleta, divisão em tarefas mensais, fila em memória, distribuição sob demanda e agregação das respostas.
- Workers: requisitam a próxima tarefa via HTTP POST, calculam soma, quantidade, mínimo, máximo e precipitação; devolvem resultados. O coordenador calcula a média anual ponderada pelo número de registros válidos e soma a precipitação.
- Escalabilidade horizontal: qualquer computador pode iniciar outro worker. Balanceamento: os workers pegam tarefas disponíveis conforme terminam as anteriores; não há divisão fixa por máquina.
- Tolerância a falhas: tarefas possuem concessão de 8 segundos; uma tarefa não devolvida retorna à fila. Tokens identificam cada tentativa e evitam aceitar respostas atrasadas/duplicadas.
- Monitoramento: o navegador consulta o estado periodicamente; workers são considerados online enquanto mantêm contato.

## Apresentação (5–7 minutos)

1. Problema e arquitetura (1 min).
2. Abrir o inicializador, mostrar o worker local e iniciar outro pelo botão do painel (1 min). Opcionalmente, conectar um notebook físico com o guia.
3. Executar demonstração offline com cadência visual e mostrar o fluxo, as células de tarefa e os resultados por worker (1 min).
4. Mostrar os logs de dois workers em terminais separados no Windows, fechar um durante o processamento e mostrar a recuperação (1–2 min).
5. Explicar limites e concluir (1 min).

Python é interpretado: não é necessário build manual. Caso o professor peça validação de compilação, `python -m py_compile dwa.py` valida sintaxe e gera bytecode; depois execute os comandos acima.

## Fonte e limitações

https://open-meteo.com/en/docs/historical-weather-api

A primeira coleta real exige internet e está sujeita à disponibilidade/limites do provedor. Após uma coleta bem-sucedida, `cache-open-meteo-2024.json` fica salvo na pasta; copie-o com o projeto para apresentar com dados reais sem internet. O modo offline usa dados gerados localmente, não é uma coleta real. As tarefas são leves: não há promessa de ganho de tempo com mais workers, e o processamento pode terminar rapidamente. O coordenador é um ponto único de falha, não tem persistência das análises e o sistema não possui autenticação. Projetado para uso didático em uma rede confiável.
