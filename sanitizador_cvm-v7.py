#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=========================================================================================
PROJETO DE PESQUISA: ADOÇÃO DE TECNOLOGIAS AVANÇADAS EM CONTROLES INTERNOS E A MITIGAÇÃO 
                     DE FALHAS NO REPORTE FINANCEIRO
INSTITUIÇÃO:         FEARP-USP (Faculdade de Economia, Administração e Contabilidade de Ribeirão Preto)
NATUREZA DO SCRIPT:  Pré-processamento de Dados e Auditoria de Tokens (NLP / Text Mining)
=========================================================================================

1. OBJETIVO DO SCRIPT
Atua como pipeline ETL para NLP. Consome os HTMLs brutos da CVM e gera duas versões 
de dados textuais (Silver Layer):
   - Versão Integral: Documento inteiro sanitizado (sem tags HTML).
   - Versão Direcionada (Targeted): Apenas recortes específicos do texto (Fatores de Risco 
     e Controles Internos), mapeados via Expressões Regulares (RegEx).

2. OTIMIZAÇÃO E PREVISIBILIDADE PARA LLMs (IA)
   - Targeted Extraction: Corta os documentos gigantescos, focando a "atenção" do modelo.
   - Token Estimator: Utiliza 'tiktoken' (padrão OpenAI) para prever custos financeiros.

3. INJEÇÃO DE CONTEXTO (METADATA PROMPTING)
   - Ancoragem Semântica: Injeta um cabeçalho estruturado nas 3 primeiras linhas de cada 
     texto sanitizado, garantindo que a IA não sofra "amnésia" sobre a origem dos dados.

4. PRESERVAÇÃO DE DADOS ESTRUTURADOS (TABLE TO MARKDOWN)
   - Conversão Inteligente: Antes de remover o HTML, o script identifica as matrizes e 
     tabelas e as converte para a sintaxe do Markdown (| Coluna 1 | Coluna 2 |). Isso 
     impede que os dados colapsem em uma "sopa de letras", permitindo que a IA leia 
     tabelas contábeis complexas sem gastar tokens desnecessários com código de formatação.

5. ARQUITETURA DE IDEMPOTÊNCIA E ALTO DESEMPENHO (CPU-BOUND)
   - Multiprocessing (ProcessPoolExecutor): Paraleliza o parsing em todos os núcleos da CPU.
   - Escrita Atômica e Logging Profissional para rastreabilidade de ponta a ponta.
=========================================================================================
"""

import os
import json
import logging
import concurrent.futures
import re
from bs4 import BeautifulSoup, NavigableString
import pandas as pd
import tiktoken

os.makedirs("dados_preprocessados", exist_ok=True)

# ==========================================
# CONFIGURAÇÃO DE LOGGING
# ==========================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler(os.path.join("dados_preprocessados", "sanitizacao_html_fre.log"), encoding='utf-8'),
        logging.StreamHandler()
    ]
)

# ==========================================
# SETUP E AMBIENTE
# ==========================================
def preparar_ambiente(caminho_arquivo='config.json'):
    if not os.path.exists(caminho_arquivo):
        logging.error(f"[FALHA] Arquivo {caminho_arquivo} não encontrado. Rode o extrator ou crie o config.")
        exit(1)
        
    with open(caminho_arquivo, 'r', encoding='utf-8') as f:
        config = json.load(f)
        
    atualizado = False
    if "diretorio_docs_txt" not in config:
        config["diretorio_docs_txt"] = os.path.join("dados_preprocessados", "documentos_fre_txt_integral")
        atualizado = True
    if "diretorio_docs_alvo" not in config:
        config["diretorio_docs_alvo"] = os.path.join("dados_preprocessados", "documentos_fre_direcionados")
        atualizado = True
    if "regex_secoes_alvo" not in config:
        config["regex_secoes_alvo"] = ["(?is)(?:fatores\\s+de\\s+risco|controles\\s+internos|compliance).*?(?=\\n\\d+\\.|\\Z)"]
        atualizado = True
        
    if atualizado:
        with open(caminho_arquivo, 'w', encoding='utf-8') as f:
            json.dump(config, f, indent=4, ensure_ascii=False)
            
    os.makedirs(config["diretorio_docs_txt"], exist_ok=True)
    os.makedirs(config["diretorio_docs_alvo"], exist_ok=True)
    
    logging.info("Ambiente de pré-processamento preparado e subdiretórios verificados.")
    return config

# ==========================================
# NÚCLEO DE LIMPEZA E AUDITORIA NLP
# ==========================================
def converter_tabelas_para_markdown(soup):
    """Localiza tabelas no HTML e as converte para o formato Markdown antes da extração de texto."""
    for table in soup.find_all('table'):
        markdown_table = []
        rows = table.find_all('tr')
        
        if not rows:
            continue
            
        for i, row in enumerate(rows):
            cols = row.find_all(['th', 'td'])
            if not cols:
                continue
                
            col_texts = []
            for col in cols:
                # Extrai o texto da célula, removendo quebras de linha e substituindo pipes (|)
                # que poderiam quebrar a formatação da tabela no Markdown
                text = col.get_text(separator=' ', strip=True)
                text = text.replace('|', '-') 
                col_texts.append(text)
            
            markdown_row = "| " + " | ".join(col_texts) + " |"
            markdown_table.append(markdown_row)
            
            # Adiciona o separador de cabeçalho após a primeira linha
            if i == 0:
                separator = "| " + " | ".join(['---'] * len(cols)) + " |"
                markdown_table.append(separator)
                
        if markdown_table:
            md_text = "\n\n" + "\n".join(markdown_table) + "\n\n"
            table.replace_with(soup.new_string(md_text))

def extrair_texto_limpo(html_content):
    """Sanitiza o HTML, traduz tabelas para Markdown e mantém apenas a semântica estrutural."""
    soup = BeautifulSoup(html_content, 'lxml')
    
    # 1. Preservação de tabelas em sintaxe suportada por LLMs
    converter_tabelas_para_markdown(soup)
    
    # 2. Destruição do lixo estrutural
    tags_para_remover = ["script", "style", "head", "meta", "noscript", "header", "footer", "svg"]
    for tag in soup(tags_para_remover):
        tag.decompose() 
        
    # 3. Extração e limpeza do espaçamento
    texto_bruto = soup.get_text(separator='\n', strip=True)
    texto_limpo = re.sub(r'\n{3,}', '\n\n', texto_bruto)
    return re.sub(r'[ \t]+', ' ', texto_limpo).strip()

def recortar_secoes_alvo(texto_completo, lista_regex):
    """Varre o texto integral e extrai blocos usando os padrões RegEx do config."""
    recortes = []
    for padrao in lista_regex:
        matches = re.findall(padrao, texto_completo)
        for match in matches:
            recortes.append(match.strip())
            
    if recortes:
        return "\n\n=== [NOVO RECORTE ENCONTRADO] ===\n\n".join(recortes)
    else:
        return "[AVISO] Nenhuma seção de interesse capturada pelo RegEx especificado."

def contar_tokens(texto):
    """Utiliza a codificação padrão da OpenAI (cl100k_base) para auditar tokens."""
    try:
        encoding = tiktoken.get_encoding("cl100k_base")
        return len(encoding.encode(texto, allowed_special="all"))
    except Exception:
        return 0

# ==========================================
# WORKER PARA PROCESSAMENTO PARALELO
# ==========================================
def worker_processamento_duplo(nome_arquivo, config):
    caminho_entrada = os.path.join(config['diretorio_docs_html'], nome_arquivo)
    
    nome_saida = nome_arquivo.replace(".html", ".txt")
    caminho_integral = os.path.join(config['diretorio_docs_txt'], nome_saida)
    caminho_alvo = os.path.join(config['diretorio_docs_alvo'], nome_saida)
    
    resultado = {
        'status': None, 'arquivo': nome_saida, 'erro': None,
        'tokens_integral': 0, 'tokens_alvo': 0
    }
    
    if os.path.exists(caminho_integral) and os.path.exists(caminho_alvo):
        if os.path.getsize(caminho_integral) > 50 and os.path.getsize(caminho_alvo) > 50:
            resultado['status'] = 'PULADO'
            with open(caminho_integral, 'r', encoding='utf-8') as f_int, open(caminho_alvo, 'r', encoding='utf-8') as f_alvo:
                resultado['tokens_integral'] = contar_tokens(f_int.read())
                resultado['tokens_alvo'] = contar_tokens(f_alvo.read())
            return resultado
            
    try:
        # Injeção de Contexto
        partes = nome_arquivo.replace(".html", "").split("_")
        cd_cvm = partes[1] if len(partes) > 1 else "N/A"
        ano = partes[2] if len(partes) > 2 else "N/A"
        versao = partes[3].replace("V", "") if len(partes) > 3 else "N/A"
        
        cabecalho_contexto = (
            f"======================================================================\n"
            f"[METADADOS DO DOCUMENTO]\n"
            f"EMPRESA (CD_CVM): {cd_cvm}\n"
            f"ANO DE REFERÊNCIA: {ano}\n"
            f"VERSÃO DO DOCUMENTO: {versao}\n"
            f"FONTE: Formulário de Referência (FRE) - CVM\n"
            f"======================================================================\n\n"
        )
    
        try:
            with open(caminho_entrada, 'r', encoding='utf-8') as f_in:
                conteudo_html = f_in.read()
        except UnicodeDecodeError:
            with open(caminho_entrada, 'r', encoding='latin1') as f_in:
                conteudo_html = f_in.read()
                
        # Processamento e Tabela para Markdown
        texto_base = extrair_texto_limpo(conteudo_html)
        texto_integral = cabecalho_contexto + texto_base
        resultado['tokens_integral'] = contar_tokens(texto_integral)
        
        with open(caminho_integral + ".tmp", 'w', encoding='utf-8') as f_out:
            f_out.write(texto_integral)
        os.replace(caminho_integral + ".tmp", caminho_integral)
        
        # Recorte
        texto_alvo_bruto = recortar_secoes_alvo(texto_base, config['regex_secoes_alvo'])
        texto_alvo = cabecalho_contexto + texto_alvo_bruto
        resultado['tokens_alvo'] = contar_tokens(texto_alvo)
        
        with open(caminho_alvo + ".tmp", 'w', encoding='utf-8') as f_out:
            f_out.write(texto_alvo)
        os.replace(caminho_alvo + ".tmp", caminho_alvo)
        
        resultado['status'] = 'SUCESSO'
        return resultado
        
    except Exception as e:
        resultado['status'] = 'ERRO'
        resultado['erro'] = str(e)
        return resultado

# ==========================================
# ORQUESTRADOR MULTIPROCESSING
# ==========================================
def orquestrar_pipeline_nlp(config):
    dir_in = config['diretorio_docs_html']
    if not os.path.exists(dir_in):
        logging.error(f"Diretório bruto '{dir_in}' não encontrado.")
        return False
        
    arquivos_html = [f for f in os.listdir(dir_in) if f.endswith('.html')]
    total_docs = len(arquivos_html)
    
    if total_docs == 0:
        logging.warning("Nenhum arquivo HTML para pré-processar.")
        return True

    logging.info(f"Iniciando Pipeline de NLP: {total_docs} arquivos utilizando {config['max_workers_processos']} núcleos de CPU...")
    
    sucessos, pulados, erros = 0, 0, 0
    total_tokens_int = 0
    total_tokens_alvo = 0

    with concurrent.futures.ProcessPoolExecutor(max_workers=config['max_workers_processos']) as executor:
        futures = {executor.submit(worker_processamento_duplo, arq, config): arq for arq in arquivos_html}
        
        for future in concurrent.futures.as_completed(futures):
            res = future.result()
            progresso_atual = sucessos + pulados + erros + 1
            
            if res['status'] == 'PULADO':
                pulados += 1
                total_tokens_int += res['tokens_integral']
                total_tokens_alvo += res['tokens_alvo']
                logging.info(f"[{progresso_atual}/{total_docs}] PULADO: {res['arquivo']}")
                
            elif res['status'] == 'SUCESSO':
                sucessos += 1
                total_tokens_int += res['tokens_integral']
                total_tokens_alvo += res['tokens_alvo']
                reducao = 100 - (res['tokens_alvo'] / max(res['tokens_integral'], 1) * 100)
                logging.info(f"[{progresso_atual}/{total_docs}] PROCESSADO: {res['arquivo']} | Redução de Tokens: -{reducao:.1f}%")
                
            elif res['status'] == 'ERRO':
                erros += 1
                logging.error(f"[{progresso_atual}/{total_docs}] ERRO em {res['arquivo']}: {res['erro']}")

    # Relatório Financeiro
    custo_por_milhao = 0.15 
    custo_integral = (total_tokens_int / 1_000_000) * custo_por_milhao
    custo_alvo = (total_tokens_alvo / 1_000_000) * custo_por_milhao
    
    relatorio = (
        "========================================================\n"
        "      RELATÓRIO DE AUDITORIA DE TOKENS E CUSTOS (IA)\n"
        "========================================================\n\n"
        f"Total de Documentos Processados: {sucessos + pulados}\n"
        f"Modelo de Contagem: tiktoken (cl100k_base)\n"
        f"Taxa de Previsão Utilizada: $ {custo_por_milhao:.2f} por 1 Milhão de Tokens\n\n"
        "1. ESTATÍSTICAS DA VERSÃO INTEGRAL (Texto Limpo Completo)\n"
        f"   - Total de Tokens: {total_tokens_int:,}\n"
        f"   - Custo Estimado na IA: $ {custo_integral:.4f}\n\n"
        "2. ESTATÍSTICAS DA VERSÃO DIRECIONADA (Targeted Extraction)\n"
        f"   - Total de Tokens: {total_tokens_alvo:,}\n"
        f"   - Custo Estimado na IA: $ {custo_alvo:.4f}\n\n"
        "3. IMPACTO DA ENGENHARIA DE DADOS E CONTEXTO\n"
        f"   - Economia Absoluta: $ {custo_integral - custo_alvo:.4f}\n"
        f"   - Redução Relativa de Ruído/Tokens: {100 - (total_tokens_alvo / max(total_tokens_int, 1) * 100):.2f}%\n"
        "========================================================"
    )
    
    caminho_relatorio = os.path.join("dados_preprocessados", "estimativa_tokens_custos.txt")
    with open(caminho_relatorio, 'w', encoding='utf-8') as f_relat:
        f_relat.write(relatorio)
        
    logging.info("\n" + relatorio)
    logging.info(f"Relatório de custos salvo em: {caminho_relatorio}")
    
    return erros == 0

# ==========================================
# EXECUÇÃO DO SCRIPT
# ==========================================
if __name__ == "__main__":
    configuracao = preparar_ambiente()
    orquestrar_pipeline_nlp(configuracao)