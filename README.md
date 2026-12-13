# SPOOK Relay

Relay em tempo real do ecossistema SPOOK: chat, tarefas, notas, leitura de e-books, mídia, finanças e assistente de IA. Roda no **Umbrel** (primário) e na **Oracle Cloud** (reserva), conectado via Tailscale.

> **Status:** repositório canônico do relay em consolidação. O serviço em produção hoje é publicado a partir de `spook-server/relay.py`; este repo concentra o código e a documentação do relay para virar a origem única.

![Arquitetura do SPOOK](docs/arquitetura.png)

## Papel no sistema

- **Android App** (PentestLink): chat, tasks, IA, reader, scans, pad, finance
- **Relay**: fonte da verdade para chat/tasks/media/relatorios/livros/pad/finance; IA com tool-call para scans/comandos no Arch
- **Arch Server**: executa scans/comandos perigosos (bridge `ia_executar_*`), métricas, terminal, overlay GTK4
- **Google Drive**: backup persistente de tudo (rclone sync bidirecional)

## Requisitos

- Python 3.10+
- rclone configurado com remote `gdrive:` (Google Drive)
- Tailscale (para comunicação Arch ↔ Relay ↔ Android)
- `.env` com variáveis abaixo

## Configuração (`.env`)

```bash
# Chaves da IA (Groq)
GROQ_API_KEY=gsk_xxx
GROQ_MODEL=openai/gpt-oss-20b

# Token de pareamento dos aparelhos (obrigatório)
SPOOK_TOKEN=seu_token_aqui

# Opcional: sobrescreve caminhos padrão
SPOOK_DADOS=/opt/spook-relay/data
SPOOK_MEDIA_DIR=/opt/spook-relay/data/media
SPOOK_RELATORIOS_DIR=/opt/spook-relay/data/relatorios
SPOOK_MEMORIA_DIR=/opt/spook-relay/data/memoria_ia

# Opcional: CORS (origens permitidas para Socket.IO)
SPOOK_CORS_ORIGINS=http://127.0.0.1:5000,http://IP_DO_TAILNET:5000

# Opcional: usuário padrão da memória IA
SPOOK_USUARIO=usuario

# Opcional: extrai fatos a cada N perguntas do usuário
SPOOK_EXTRACAO_CADA=6
```

O token `SPOOK_TOKEN` deve ser **idêntico** ao usado no Arch (`~/.pentestlink/token_sessao.txt`) e no app Android (`Pareamento.obterToken()`).

## Como rodar

```bash
# 1. Clone e entre
git clone https://github.com/0v3rgod/spook-relay.git
cd spook-relay

# 2. Venv + deps
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 3. Configure .env (copie .env.example e edite)
cp .env.example .env
# edite .env com suas chaves

# 4. Teste
python relay.py
# Sobe em http://0.0.0.0:5000 por padrão.
# Em produção, restrinja ao tailnet (host=IP do Tailscale) ou mantenha o
# firewall dropando 5000 fora da interface tailscale0.
# Health check: curl http://127.0.0.1:5000/healthz  →  "OK"
```

## Systemd (produção)

```ini
# /etc/systemd/system/spook-relay.service
[Unit]
Description=SPOOK Relay (Flask + Socket.IO)
After=network-online.target tailscale.service
Wants=network-online.target

[Service]
Type=simple
User=SEU_USUARIO
WorkingDirectory=/opt/spook-relay
Environment=PYTHONUNBUFFERED=1
Environment=SPOOK_REMOTE=gdrive:SPOOK
Environment=SPOOK_DADOS=/opt/spook-relay/data
Environment=SPOOK_MEDIA_DIR=/opt/spook-relay/data/media
Environment=SPOOK_RELATORIOS_DIR=/opt/spook-relay/data/relatorios
Environment=SPOOK_REFRESHER=1
ExecStart=/opt/spook-relay/.venv/bin/python relay.py
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now spook-relay.service
```

## Endpoints principais

| Método | Rota | Auth | Descrição |
|--------|------|------|-----------|
| GET | `/healthz` | não | Health check |
| GET | `/api/connected` | Bearer | Clientes Socket.IO conectados |
| Socket | `/` (default ns) | token no connect | chat, tasks, pad, notificações, IA tool-call |
| Socket | `/ia` | token no connect | `chat_ia_perguntar` / `chat_ia_resposta` |
| GET | `/livros` | Bearer | Lista prateleira (fichas por bookId) |
| POST | `/livros` | Bearer + multipart | Publica livro (arquivo + ficha) |
| GET | `/livros/<id>` | Bearer | Obtém ficha do livro |
| POST | `/livros/<id>` | Bearer + JSON | Atualiza posição/leitura (LWW) |
| GET | `/livros/<id>/arquivo` | Bearer | Download do arquivo (Range) |
| DELETE | `/livros/<id>` | Bearer | Tombstone (remove da lista, arquivo fica no Drive) |
| GET | `/media` | Bearer | Lista arquivos de mídia (bytes, mtime) |
| POST | `/upload` | Bearer + multipart | Upload de mídia/relatório |
| GET | `/media/<file>` | Bearer | Download de mídia |
| GET | `/relatorios` | Bearer | Lista relatórios (agrupa por base, mostra .docx) |
| GET | `/relatorios/<base>` | Bearer | Download do relatório (texto) |
| DELETE | `/relatorios` | Bearer + JSON | Apaga relatórios (`{"nomes": [...]}`) |
| GET | `/pad` | Bearer | Lista notas sincronizadas |
| POST | `/pad` | Bearer + JSON | Cria/atualiza nota (merge 3 vias) |
| GET | `/finance` | Bearer | Lista despesas/parcelas |
| GET | `/finance/calendar` | Bearer | Parcelas agrupadas por dia (mês/ano) |
| GET | `/ia/memoria` | Bearer | Ver/editar memória de longo prazo da IA |

## IA (modelo no relay + tool-call)

O relay usa o modelo configurado no ambiente (Ollama no Umbrel; Groq como alternativa). O namespace `/ia` aceita `chat_ia_perguntar` com `{pergunta, sessao_id, usuario}`.  
Quando a IA pede ação, devolve **apenas** JSON:

```json
<system>
{"tool_call": {"acao": "executar_scan", "params": {"scan": "COMMON PORTS", "alvo": "192.168.0.1"}}}
</system>
```

Ações permitidas (allowlist no relay):
- `executar_scan` — params: `scan` (nome do catálogo), `alvo` (IP/CIDR/host)
- `executar_comando_notebook` — params: `comando` (nome do catálogo do Arch)
- `obter_info_sistema` — sem params

O relay encaminha via Socket.IO para o Arch (`ia_executar_scan|comando|info`), que executa localmente e devolve o resultado. O relay continua a conversa com a IA e emite a resposta final em `chat_ia_resposta`.

**Segurança**: comandos destrutivos (`shutdown`, `reboot`, `suspend`) têm `"confirmar": true` no catálogo e são **recusados** pela IA (o app pede confirmação na tela; a IA não consegue confirmar).

## Decisões de segurança

Premissas: o relay só é alcançável pelo tailnet (firewall dropa 5000 fora de `tailscale0`) e todo cliente precisa do mesmo `SPOOK_TOKEN` do app e do Arch.

- **Autenticação**: namespace default e `/ia` exigem token no `connect`; rotas HTTP usam `Authorization: Bearer`. Comparação com `hmac.compare_digest`; o token nunca é logado.
- **Prompt injection**: resultado de scan/rede volta ao modelo marcado como `DADO NAO CONFIAVEL`; a IA não recebe permissão para seguir instruções contidas nele.
- **Allowlist de ações**: só nomes do catálogo (`executar_scan`, `executar_comando_notebook`, tasks/notas/finanças) e nunca shutdown/reboot/suspend. Alvo de scan é validado por regex (IP/host/CIDR/URL simples).
- **Limite de passos**: no máximo 2 `tool_call`s por pergunta do usuário.
- **Upload/mídia**: extensões executáveis (HTML, SVG, JS) são recusadas, nomes são sanitizados e não sobrescrevem arquivos; `/media/<arquivo>` exige Bearer e responde com `X-Content-Type-Options: nosniff`.
- **Leitura**: `/reading/<arquivo>` só aceita `.pdf` e usa `basename`, sem path traversal.
- **CORS**: restrito por `SPOOK_CORS_ORIGINS` (sem `*`).
- **Rotação**: se o token já apareceu em código/histórico, gere outro e atualize relay, Arch e app juntos.

Fora do escopo: comprometimento da VM, da conta Google ou do próprio aparelho pareado — nesses casos o atacante já tem o token.

## Sincronismo com Google Drive

- `rclone sync --fast-list --update gdrive:SPOOK/... data/...` (bidirecional)
- Chat: um arquivo `.json` por mensagem em `gdrive:SPOOK/chat/`
- Tasks: um arquivo por task em `gdrive:SPOOK/tasks/<id>.json`
- Livros: ficha em `gdrive:SPOOK/reading/livros/<bookId>.json`, arquivo em `gdrive:SPOOK/reading/arquivos/<bookId>.<ext>`
- Relatórios: `gdrive:SPOOK/relatorios/<base>.docx` (editável no Google Docs)
- Pad: `gdrive:SPOOK/pad/<id>.json` + histórico
- Finance: `gdrive:SPOOK/finance/expenses.json`

O guard timer (`spook-relay-guard.timer`, a cada 5 min) restaura `relay.py.good` se endpoints críticos sumirem.

## Desenvolvimento

```bash
# Testes rápidos
TOKEN=$(cat ~/.pentestlink/token_sessao.txt)
for r in /livros /pad /media /relatorios /finance /api/connected /ia/memoria; do
  curl -s -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:5000$r" -o /dev/null -w "%{http_code} $r\n"
done
```

## English summary

**SPOOK Relay** is the realtime brain of the stack: a Flask + Socket.IO service that keeps chat, tasks, media, books, notes, finance and AI state in sync across devices. It runs on an Umbrel (primary) and an Oracle Cloud VM (reserve) inside a private Tailscale tailnet, persists everything to Google Drive through rclone, and forwards AI tool-calls (scans and system commands) to the Arch server. Clients authenticate with the shared pairing token, the AI only picks actions from an allowlist, destructive commands require human confirmation, and untrusted scan output is fenced before going back to the model.

## Licença

MIT — uso pessoal/estudo. O código é público para portfólio; não use em produção sem revisão de segurança.
