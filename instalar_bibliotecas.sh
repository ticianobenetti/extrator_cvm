#!/bin/bash

# ==============================================================================
# SCRIPT DE INSTALAÇÃO DE DEPENDÊNCIAS - PROJETO FEARP-USP
# Extração, Pré-processamento e Auditoria de Dados da CVM (Archival Research)
# ==============================================================================

echo "Iniciando a instalacao das bibliotecas necessarias para a pesquisa..."

pip install --upgrade pip

# 0. COMPILADOR RUST: Necessário para o TikToken
curl --proto '=https' --tlsv1.3 -sSf https://sh.rustup.rs | sh

# 1. PANDAS: O motor principal de analise de dados (Dataframes).
# Utilizado no Script 1 (Extrator) para ler os arquivos CSV da CVM, aplicar 
# filtros setoriais e cruzar os dados do FRE com as contas de faturamento da DFP.
pip install pandas

# 2. REQUESTS: A biblioteca padrao para conexoes de rede (HTTP).
# Utilizada no Script 1 (Extrator) para acessar os servidores da CVM, realizar os
# downloads e suportar a estrategia de 'Retry' em caso de instabilidades na rede.
pip install requests

# 3. BEAUTIFULSOUP4: A ferramenta essencial para mineraçao de texto.
# Utilizada no Script 2 (Sanitizador) para varrer a arvore DOM (tags, scripts, styles)
# dos arquivos HTML brutos e extrair estritamente o conteudo semantico.
pip install beautifulsoup4

# 4. LXML: O motor (parser) de altissimo desempenho escrito em C.
# Utilizado pelo BeautifulSoup no Script 2. Ele garante que a sanitizacao
# de milhares de documentos gigantescos ocorra em fracao de segundos,
# maximizando o uso da CPU no processo de multithreading (ProcessPoolExecutor).
pip install lxml

# 5. TIKTOKEN: O tokenizador oficial da OpenAI (NOVO).
# Utilizado no Script 2 (Sanitizador) para contar de forma exata a quantidade 
# de tokens (cl100k_base) consumidos pelas versoes integrais e direcionadas dos textos.
# É a espinha dorsal do nosso relatorio de viabilidade financeira e custos de IA.
pip install tiktoken

# 6. PLAYWRIGHT: headless browser para evadir WAF usando o motor chromium
pip install playwright
playwright install chromium
playwright install-deps

echo "=============================================================================="
echo "Instalacao concluida! O ambiente de pesquisa esta 100% configurado."
echo "Para executar os modulos, nao esqueca de dar permissao de execucao no Linux:"
echo "chmod +x extrator_cvm.py sanitizador_cvm.py setup.sh"
echo "=============================================================================="