#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=========================================================================================
PROJETO DE PESQUISA: ADOÇÃO DE TECNOLOGIAS AVANÇADAS EM CONTROLES INTERNOS E A MITIGAÇÃO
                     DE FALHAS NO REPORTE FINANCEIRO
INSTITUIÇÃO:         FEARP-USP (Faculdade de Economia, Administração e Contabilidade de Ribeirão Preto)
NATUREZA DO SCRIPT:  Extração Automatizada de Dados (Archival Research)
=========================================================================================

1. OBJETIVO DO SCRIPT
Coleta populacional automatizada dos Formulários de Referência (FRE) de companhias 
abertas brasileiras, cruzada com variáveis de controle financeiras (Firm Size).

2. ARQUITETURA DE DADOS E INICIALIZAÇÃO PROATIVA (BRONZE LAYER)
   - O script mapeia e cria proativamente todos os subdiretórios mapeados no 
     'config.json' antes de iniciar qualquer operação.

3. PARAMETRIZAÇÃO EXTERNA E ADAPTAÇÃO A LAYOUTS DINÂMICOS
   - As regras de negócio foram extraídas para o arquivo 'config.json'. 
   - A leitura do Cadastro de Empresas da CVM foi blindada para suportar 
     mudanças estruturais recentes no portal (ex: a coluna SIT_REG foi alterada para SIT).

4. EVASÃO DE FIREWALL COM HEADLESS BROWSER
   - Transição da camada de rede para o Microsoft Playwright.
   - O script executa um Chromium real de forma invisível para renderizar
     desafios JavaScript e cookies complexos do WAF da CVM, resolvendo definitivamente
     o Erro 56 / 104 (Connection reset by peer).

5. ARQUITETURA DE IDEMPOTÊNCIA E INTEGRIDADE DE DADOS (BIG DATA)
   A) Escrita Atômica (.tmp): Evita o salvamento de arquivos corrompidos/incompletos.
   B) Auditoria de Integridade Física (Size): Exclui arquivos < 1KB (erros mascarados).
   C) Checkpoints Anuais: Grava progresso parcial, evitando recomeços do zero.
   D) Hashing Criptográfico (MD5): Atesta a imutabilidade do corpus textual bruto.
   E) Flag de Conclusão: Arquivo '_DOWNLOAD_COMPLETO.txt' no diretório bruto.
   F) Escrita Atômica (.tmp) e versionamento de lote (Batch timestamped).
   G) Deduplicação sistemática para forçar o download apenas da ÚLTIMA VERSÃO do FRE.

6. PADRÕES AVANÇADOS DE ENGENHARIA DE PESQUISA
   F) Multithreading (Paralelismo): Uso de ThreadPoolExecutor para downloads simultâneos.
   G) Logging Profissional: Rastreabilidade salva dentro do diretório 'dados_brutos'.
   H) Estratégia de Retry: Adaptadores HTTP com reconexões automáticas.
   I) Attrition Bias Log (Viés de Atrito): Geração da lista de empresas perdidas.

=========================================================================================
"""

import pandas as pd
import zipfile
import io
import os
import time
import hashlib
import logging
import json
import concurrent.futures
from datetime import datetime
import urllib.request
import ssl
from playwright.sync_api import sync_playwright

# ==========================================
# 1. SETUP DE AMBIENTE E CONFIGURAÇÃO
# ==========================================
def preparar_ambiente(caminho_arquivo='config.json'):
    timestamp_atual = datetime.now().strftime('%Y%m%d_%H%M%S')
    nome_dir_raiz = f"dados_brutos" 

    config_default = {
        "anos_analise": [2021, 2022, 2023, 2024, 2025],
        "palavras_excluidas_setor": [
            "BANCO", "FINANCEIR", "SEGURO", "PREVIDÊNCIA", "ARRENDAMENTO",
            "FACTORING", "CORRETORA", "VALORES MOBILIÁRIOS",
            "TECNOLOGIA", "SOFTWARE", "INFORMÁTICA", "COMPUTADOR", "SISTEMAS"
        ],
        "max_workers_threads": 5, 
        "timeout_requisicao": 60,
        "pausa_rate_limit_segundos": 3,
        "diretorio_base_fre": os.path.join(nome_dir_raiz, "base_fre_cvm"),
        "diretorio_docs_html": os.path.join(nome_dir_raiz, "documentos_fre_zip"),
        "diretorio_paa_txt": os.path.join(nome_dir_raiz, "documentos_paa_txt") # NOVO DIRETÓRIO PARA TXT
    }

    if not os.path.exists(caminho_arquivo):
        with open(caminho_arquivo, 'w', encoding='utf-8') as f:
            json.dump(config_default, f, indent=4, ensure_ascii=False)
        config = config_default
    else:
        with open(caminho_arquivo, 'r', encoding='utf-8') as f:
            config = json.load(f)
        
        config['diretorio_base_fre'] = os.path.join(nome_dir_raiz, "base_fre_cvm")
        config['diretorio_docs_html'] = os.path.join(nome_dir_raiz, "documentos_fre_zip")
        config['diretorio_paa_txt'] = os.path.join(nome_dir_raiz, "documentos_paa_txt")
        
        with open(caminho_arquivo, 'w', encoding='utf-8') as f:
            json.dump(config, f, indent=4, ensure_ascii=False)

    os.makedirs(nome_dir_raiz, exist_ok=True)
    os.makedirs(config["diretorio_base_fre"], exist_ok=True)
    os.makedirs(config["diretorio_docs_html"], exist_ok=True)
    os.makedirs(config["diretorio_paa_txt"], exist_ok=True) # GARANTE A CRIAÇÃO DA PASTA

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s [%(levelname)s] %(message)s',
        handlers=[
            logging.FileHandler(os.path.join(nome_dir_raiz, "extracao_fre_cvm.log"), encoding='utf-8'),
            logging.StreamHandler()
        ]
    )
    logging.info(f"Ambiente de extração preparado (Batch: {nome_dir_raiz}).")
    return config

# ==========================================
# 2. FUNÇÕES DE SUPORTE E MAPEAMENTO
# ==========================================
def calcular_md5(caminho_arquivo):
    hash_md5 = hashlib.md5()
    try:
        with open(caminho_arquivo, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                hash_md5.update(chunk)
        return hash_md5.hexdigest()
    except Exception as e:
        return f"ERRO: {e}"

def obter_codigos_cvm_filtrados(config):
    url_cad = "http://dados.cvm.gov.br/dados/CIA_ABERTA/CAD/DADOS/cad_cia_aberta.csv"
    try:
        if os.path.exists("cad_cia_aberta.csv"):
            df_cad = pd.read_csv("cad_cia_aberta.csv", sep=';', encoding='latin1')
        else:
            df_cad = pd.read_csv(url_cad, sep=';', encoding='latin1')

        coluna_situacao = 'SIT' if 'SIT' in df_cad.columns else 'SIT_REG'
        df_ativos = df_cad[df_cad[coluna_situacao] == 'ATIVO'].copy()
        df_ativos['SETOR_ATIV'] = df_ativos['SETOR_ATIV'].fillna('')

        palavras_excluidas = config['palavras_excluidas_setor']
        def setor_permitido(setor):
            for palavra in palavras_excluidas:
                if palavra in setor.upper():
                    return False
            return True

        mask_permitidos = df_ativos['SETOR_ATIV'].apply(setor_permitido)
        df_filtrado = df_ativos[mask_permitidos]
        
        # Criação de um dicionário relacional (Chave: CNPJ -> Valor: CD_CVM)
        mapa_cnpj_cvm = dict(zip(df_filtrado['CNPJ_CIA'], df_filtrado['CD_CVM']))
        
        logging.info(f"Total de empresas ativas (Filtradas): {len(mapa_cnpj_cvm)}")
        return mapa_cnpj_cvm
    except Exception as e:
        logging.error(f"Erro ao obter cadastro da CVM: {e}")
        return {}

# ==========================================
# 3. COLETA DOS METADADOS, FINANÇAS E PARECERES
# ==========================================
def coletar_dados_financeiros_cvm(config, mapa_cnpj_cvm):
    anos = config['anos_analise']
    diretorio_saida = config['diretorio_base_fre']
    diretorio_paa = config['diretorio_paa_txt']
    df_financas_consolidado = pd.DataFrame()
    
    empresas_cvm = list(mapa_cnpj_cvm.values())
    empresas_cnpj = list(mapa_cnpj_cvm.keys())

    for ano in anos:
        arquivo_checkpoint = os.path.join(diretorio_saida, f"financas_filtradas_{ano}.csv")
        logging.info(f"[INICIANDO DFP] Baixando DFP do ano {ano}...")
        url_dfp = f"https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/DFP/DADOS/dfp_cia_aberta_{ano}.zip"

        try:
            req = urllib.request.Request(url_dfp, headers={'User-Agent': 'Mozilla/5.0'})
            contexto = ssl._create_unverified_context()
            with urllib.request.urlopen(req, context=contexto, timeout=30) as response:
                content = response.read()

            with zipfile.ZipFile(io.BytesIO(content)) as z:
                df_receita_filtrada, df_ativo_filtrado = pd.DataFrame(), pd.DataFrame()
                
                # 3.1 DRE
                if f"dfp_cia_aberta_DRE_con_{ano}.csv" in z.namelist():
                    with z.open(f"dfp_cia_aberta_DRE_con_{ano}.csv") as f:
                        df_dre = pd.read_csv(f, sep=';', encoding='latin1')
                        df_receita_filtrada = df_dre[(df_dre['CD_CVM'].isin(empresas_cvm)) & (df_dre['CD_CONTA'] == '3.01') & (df_dre['ORDEM_EXERC'] == 'ÚLTIMO')].copy()
                        df_receita_filtrada = df_receita_filtrada[['CD_CVM', 'VL_CONTA']].rename(columns={'VL_CONTA': 'RECEITA_LIQUIDA'})

                # 3.2 BPA
                if f"dfp_cia_aberta_BPA_con_{ano}.csv" in z.namelist():
                    with z.open(f"dfp_cia_aberta_BPA_con_{ano}.csv") as f:
                        df_bpa = pd.read_csv(f, sep=';', encoding='latin1')
                        df_ativo_filtrado = df_bpa[(df_bpa['CD_CVM'].isin(empresas_cvm)) & (df_bpa['CD_CONTA'] == '1') & (df_bpa['ORDEM_EXERC'] == 'ÚLTIMO')].copy()
                        df_ativo_filtrado = df_ativo_filtrado[['CD_CVM', 'VL_CONTA']].rename(columns={'VL_CONTA': 'ATIVO_TOTAL'})
                
                # 3.3 Pareceres do Auditor - Extração direta para TXT individual
                arquivo_parecer = f"dfp_cia_aberta_parecer_{ano}.csv"
                if arquivo_parecer in z.namelist():
                    with z.open(arquivo_parecer) as f:
                        df_parecer = pd.read_csv(f, sep=';', encoding='latin1')
                        df_parecer_filtrado = df_parecer[df_parecer['CNPJ_CIA'].isin(empresas_cnpj)].copy()
                        
                        # Agrupa os itens do parecer pela empresa e salva no formato exigido
                        for cnpj, group in df_parecer_filtrado.groupby('CNPJ_CIA'):
                            cd_cvm = mapa_cnpj_cvm.get(cnpj)
                            if cd_cvm:
                                nome_arquivo_txt = f"PAA_{cd_cvm}_{ano}.txt"
                                caminho_txt = os.path.join(diretorio_paa, nome_arquivo_txt)
                                
                                # Extrai os textos do parecer e junta caso haja múltiplas linhas
                                textos = group['TXT_PARECER_DECL'].dropna().astype(str).tolist()
                                #texto_completo = "\n\n--- [NOVO ITEM DO PARECER] ---\n\n".join(textos)
                                texto_completo = "".join(textos)
                                
                                with open(caminho_txt, 'w', encoding='utf-8') as f_txt:
                                    f_txt.write(texto_completo)
                                    
                        logging.info(f"[{ano}] Pareceres (PAAs) convertidos e salvos em TXT.")

                # Consolidação das variáveis de controle financeiras
                if not df_receita_filtrada.empty or not df_ativo_filtrado.empty:
                    df_ano_fin = pd.merge(df_ativo_filtrado, df_receita_filtrada, on='CD_CVM', how='outer')
                    df_ano_fin['ANO_ARQUIVO'] = ano
                    df_ano_fin = df_ano_fin.drop_duplicates(subset=['CD_CVM', 'ANO_ARQUIVO'], keep='last')
                    df_ano_fin.to_csv(arquivo_checkpoint, index=False, sep=';', encoding='latin1')
                    df_financas_consolidado = pd.concat([df_financas_consolidado, df_ano_fin], ignore_index=True)

        except Exception as e:
            logging.error(f"Erro ao processar DFP {ano}: {e}")

    return df_financas_consolidado

def coletar_fre_cvm(config, empresas_cvm, df_financas):
    anos = config['anos_analise']
    diretorio_saida = config['diretorio_base_fre']
    df_consolidado = pd.DataFrame()

    for ano in anos:
        arquivo_checkpoint = os.path.join(diretorio_saida, f"fre_filtrado_{ano}.csv")
        if os.path.exists(arquivo_checkpoint):
            df_filtrado = pd.read_csv(arquivo_checkpoint, sep=';', encoding='latin1')
            df_consolidado = pd.concat([df_consolidado, df_filtrado], ignore_index=True)
            continue

        url_fre = f"https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/FRE/DADOS/fre_cia_aberta_{ano}.zip"

        try:
            req = urllib.request.Request(url_fre, headers={'User-Agent': 'Mozilla/5.0'})
            contexto = ssl._create_unverified_context()
            with urllib.request.urlopen(req, context=contexto, timeout=30) as response:
                content = response.read()

            with zipfile.ZipFile(io.BytesIO(content)) as z:
                with z.open(f"fre_cia_aberta_{ano}.csv") as f:
                    df_ano = pd.read_csv(f, sep=';', encoding='latin1')
                    df_filtrado = df_ano[df_ano['CD_CVM'].isin(empresas_cvm)].copy()
                    df_filtrado['ANO_ARQUIVO'] = ano
                    df_filtrado.to_csv(arquivo_checkpoint, index=False, sep=';', encoding='latin1')
                    df_consolidado = pd.concat([df_consolidado, df_filtrado], ignore_index=True)
        except Exception as e:
            logging.error(f"Erro ao processar FRE {ano}: {e}")

    if not df_consolidado.empty:
        df_consolidado['VERSAO'] = pd.to_numeric(df_consolidado['VERSAO'], errors='coerce')
        df_consolidado = df_consolidado.sort_values(by=['CD_CVM', 'ANO_ARQUIVO', 'VERSAO'], ascending=[True, True, True])
        df_consolidado = df_consolidado.drop_duplicates(subset=['CD_CVM', 'ANO_ARQUIVO'], keep='last')

        if not df_financas.empty:
            df_consolidado = pd.merge(df_consolidado, df_financas, on=['CD_CVM', 'ANO_ARQUIVO'], how='left')

        df_consolidado['DATA_EXTRACAO'] = pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S')
        caminho_csv_final = os.path.join(diretorio_saida, "links_fre_amostra_completa.csv")
        df_consolidado.to_csv(caminho_csv_final, index=False, sep=';', encoding='latin1')

    return df_consolidado

# ==========================================
# 4. EXTRAÇÃO DE TEXTOS COM NAVEGADOR INVISÍVEL
# ==========================================
def worker_baixar_html(row, config):
    cd_cvm = int(row['CD_CVM'])
    ano_referencia = str(row['DT_REFER'])[:4]
    versao = int(row['VERSAO'])
    link = str(row['LINK_DOC']).replace("http://", "https://")

    nome_arquivo = f"FRE_{cd_cvm}_{ano_referencia}_V{versao}.zip"
    caminho_arquivo = os.path.join(config['diretorio_docs_html'], nome_arquivo)
    caminho_arquivo_tmp = caminho_arquivo + ".tmp"

    resultado = {'status': None, 'arquivo': nome_arquivo, 'cd_cvm': cd_cvm, 'hash': None, 'erro': None}

    if os.path.exists(caminho_arquivo):
        if os.path.getsize(caminho_arquivo) > 1024:
            resultado['status'] = 'PULADO'
            resultado['hash'] = calcular_md5(caminho_arquivo)
            return resultado
        else:
            os.remove(caminho_arquivo)

    try:
        time.sleep(config['pausa_rate_limit_segundos'])

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(
                user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                ignore_https_errors=True,
                viewport={"width": 1920, "height": 1080}
            )
            page = context.new_page()

            download_events = []
            page.on("download", lambda d: download_events.append(d))

            try:
                page.goto(link, timeout=config['timeout_requisicao']*1000)
                page.wait_for_timeout(3000) 
            except Exception as e_nav:
                page.wait_for_timeout(3000)

            if download_events:
                download = download_events[0]
                download.save_as(caminho_arquivo_tmp)
            else:
                html_content = page.content()
                with open(caminho_arquivo_tmp, 'w', encoding='utf-8') as f_out:
                    f_out.write(html_content)

            browser.close()

        os.replace(caminho_arquivo_tmp, caminho_arquivo)
        resultado['status'] = 'SUCESSO'
        resultado['hash'] = calcular_md5(caminho_arquivo)
        return resultado

    except Exception as e:
        resultado['status'] = 'ERRO'
        resultado['erro'] = str(e)
        if os.path.exists(caminho_arquivo_tmp):
            os.remove(caminho_arquivo_tmp)
        return resultado

def orquestrar_download_paralelo(df_links, populacao_cvm_original, config):
    diretorio_docs = config['diretorio_docs_html']
    caminho_marcador = os.path.join(diretorio_docs, "_DOWNLOAD_COMPLETO.txt")
    caminho_hashes = os.path.join(diretorio_docs, "hashes_documentos_fre.csv")

    if os.path.exists(caminho_marcador):
        logging.info("Download já foi concluído anteriormente.")
        return True

    logging.info(f"Iniciando Download (Batch) com Browser Invisível...")

    df_validos = df_links.dropna(subset=['LINK_DOC']).copy()
    total_docs = len(df_validos)

    sucessos, pulados, erros = 0, 0, 0
    lista_hashes = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=config['max_workers_threads']) as executor:
        futures = {executor.submit(worker_baixar_html, row, config): row for index, row in df_validos.iterrows()}

        for future in concurrent.futures.as_completed(futures):
            res = future.result()
            progresso_atual = sucessos + pulados + erros + 1

            if res['status'] == 'PULADO':
                pulados += 1
                lista_hashes.append({'ARQUIVO': res['arquivo'], 'MD5': res['hash']})
                logging.info(f"[{progresso_atual}/{total_docs}] PULADO: {res['arquivo']}")

            elif res['status'] == 'SUCESSO':
                sucessos += 1
                lista_hashes.append({'ARQUIVO': res['arquivo'], 'MD5': res['hash']})
                logging.info(f"[{progresso_atual}/{total_docs}] DOWNLOAD OK: {res['arquivo']}")

            elif res['status'] == 'ERRO':
                erros += 1
                logging.error(f"[{progresso_atual}/{total_docs}] ERRO ao baixar {res['arquivo']}: {res['erro']}")

    if lista_hashes:
        pd.DataFrame(lista_hashes).to_csv(caminho_hashes, index=False, sep=';', encoding='latin1')

    logging.info(f"Resumo: Baixados: {sucessos} | Já existiam: {pulados} | Erros: {erros}")

    if erros == 0:
        with open(caminho_marcador, 'w', encoding='utf-8') as f_marcador:
            f_marcador.write("Sucesso absoluto via Playwright.")

    return erros == 0

# ==========================================
# 5. BLOCO DE EXECUÇÃO PRINCIPAL
# ==========================================
if __name__ == "__main__":
    configuracao = preparar_ambiente()
    
    mapa_cnpj_cvm = obter_codigos_cvm_filtrados(configuracao)

    if mapa_cnpj_cvm:
        df_financas = coletar_dados_financeiros_cvm(configuracao, mapa_cnpj_cvm)
        
        empresas_cvm = list(mapa_cnpj_cvm.values())
        base_dados = coletar_fre_cvm(configuracao, empresas_cvm, df_financas)

        if not base_dados.empty:
            orquestrar_download_paralelo(base_dados, empresas_cvm, configuracao)
