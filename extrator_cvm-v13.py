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
     'config.json' (ex: 'dados_brutos', 'base_fre_cvm', 'documentos_fre_html') 
     antes de iniciar qualquer operação, garantindo que o lago de dados exista.

3. PARAMETRIZAÇÃO EXTERNA (DATA DECOUPLING)
   Todas as regras de negócio foram extraídas para o arquivo 'config.json'. 

4. ARQUITETURA DE IDEMPOTÊNCIA E INTEGRIDADE DE DADOS (BIG DATA)
   A) Escrita Atômica (.tmp): Evita o salvamento de arquivos corrompidos/incompletos.
   B) Auditoria de Integridade Física (Size): Exclui arquivos < 1KB (erros mascarados).
   C) Checkpoints Anuais: Grava progresso parcial, evitando recomeços do zero.
   D) Hashing Criptográfico (MD5): Atesta a imutabilidade do corpus textual bruto.
   E) Flag de Conclusão: Arquivo '_DOWNLOAD_COMPLETO.txt' no diretório bruto.

5. PADRÕES AVANÇADOS DE ENGENHARIA DE PESQUISA
   F) Multithreading (Paralelismo): Uso de ThreadPoolExecutor para downloads simultâneos.
   G) Logging Profissional: Rastreabilidade salva dentro do diretório 'dados_brutos'.
   H) Estratégia de Retry: Adaptadores HTTP com reconexões automáticas.
   I) Proveniência Temporal (Timestamping): Ancoragem da data exata de extração na base.
   J) Attrition Bias Log (Viés de Atrito): Geração da lista de empresas perdidas.
=========================================================================================
"""

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import zipfile
import io
import os
import time
import hashlib
import logging
import json
import concurrent.futures

# ==========================================
# SETUP DE AMBIENTE E CONFIGURAÇÃO
# ==========================================
def preparar_ambiente(caminho_arquivo='config.json'):
    """Lê configurações, cria toda a árvore de diretórios e inicia o logger."""
    config_default = {
        "anos_analise": [2021, 2022, 2023, 2024, 2025],
        "palavras_excluidas_setor": [
            "BANCO", "FINANCEIR", "SEGURO", "PREVIDÊNCIA", "ARRENDAMENTO", 
            "FACTORING", "CORRETORA", "VALORES MOBILIÁRIOS",
            "TECNOLOGIA", "SOFTWARE", "INFORMÁTICA", "COMPUTADOR", "SISTEMAS"
        ],
        "max_workers_threads": 5,
        "timeout_requisicao": 20,
        "pausa_rate_limit_segundos": 1,
        "diretorio_base_fre": os.path.join("dados_brutos", "base_fre_cvm"),
        "diretorio_docs_html": os.path.join("dados_brutos", "documentos_fre_html")
    }

    # Carrega ou cria JSON
    if not os.path.exists(caminho_arquivo):
        print(f"[SETUP] Arquivo '{caminho_arquivo}' não encontrado. Criando padrão...")
        with open(caminho_arquivo, 'w', encoding='utf-8') as f:
            json.dump(config_default, f, indent=4, ensure_ascii=False)
        config = config_default
    else:
        with open(caminho_arquivo, 'r', encoding='utf-8') as f:
            config = json.load(f)
            
    # Cria os subdiretórios proativamente
    os.makedirs("dados_brutos", exist_ok=True)
    os.makedirs(config["diretorio_base_fre"], exist_ok=True)
    os.makedirs(config["diretorio_docs_html"], exist_ok=True)
    
    # Inicia o Logging apenas após garantir que a pasta raiz existe
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s [%(levelname)s] %(message)s',
        handlers=[
            logging.FileHandler(os.path.join("dados_brutos", "extracao_fre_cvm.log"), encoding='utf-8'),
            logging.StreamHandler()
        ]
    )
    logging.info("Ambiente de extração preparado e subdiretórios verificados.")
    return config

# ==========================================
# FUNÇÕES DE SUPORTE
# ==========================================
def criar_sessao_resiliente():
    session = requests.Session()
    retry = Retry(connect=3, read=3, backoff_factor=1, status_forcelist=[500, 502, 503, 504])
    adapter = HTTPAdapter(max_retries=retry)
    session.mount('http://', adapter)
    session.mount('https://', adapter)
    session.headers.update({'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Academic Research FEARP-USP'})
    return session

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
    logging.info("Acessando o Cadastro de Companhias Abertas da CVM...")
    url_cad = "http://dados.cvm.gov.br/dados/CIA_ABERTA/CAD/DADOS/cad_cia_aberta.csv"
    
    try:
        df_cad = pd.read_csv(url_cad, sep=';', encoding='latin1')
        df_ativos = df_cad[df_cad['SIT_REG'] == 'ATIVO'].copy()
        df_ativos['SETOR_ATIV'] = df_ativos['SETOR_ATIV'].fillna('')
        
        palavras_excluidas = config['palavras_excluidas_setor']
        
        def setor_permitido(setor):
            setor_upper = setor.upper()
            for palavra in palavras_excluidas:
                if palavra in setor_upper:
                    return False
            return True
            
        mask_permitidos = df_ativos['SETOR_ATIV'].apply(setor_permitido)
        df_filtrado = df_ativos[mask_permitidos]
        
        todos_codigos_cvm = df_filtrado['CD_CVM'].unique().tolist()
        
        logging.info(f"Total de empresas ativas: {len(df_ativos)}")
        logging.info(f"Total de empresas (sem Finanças/TI): {len(todos_codigos_cvm)}")
        return todos_codigos_cvm
    except Exception as e:
        logging.error(f"Erro ao obter o cadastro da CVM: {e}")
        return []

def coletar_dados_financeiros_cvm(config, empresas_cvm, session):
    anos = config['anos_analise']
    diretorio_saida = config['diretorio_base_fre']
    df_financas_consolidado = pd.DataFrame()
    
    logging.info("Iniciando a extração de Dados Financeiros (Ativo Total e Receita Líquida)...")
    
    for ano in anos:
        arquivo_checkpoint = os.path.join(diretorio_saida, f"financas_filtradas_{ano}.csv")
        
        if os.path.exists(arquivo_checkpoint):
            logging.info(f"[PULANDO DFP] Finanças de {ano} já no disco. Carregando checkpoint...")
            df_filtrado = pd.read_csv(arquivo_checkpoint, sep=';', encoding='latin1')
            df_financas_consolidado = pd.concat([df_financas_consolidado, df_filtrado], ignore_axis=True)
            continue
            
        logging.info(f"[INICIANDO DFP] Baixando DFP do ano {ano}...")
        url_dfp = f"http://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/DFP/DADOS/dfp_cia_aberta_{ano}.zip"
        
        try:
            response = session.get(url_dfp, stream=True, timeout=config['timeout_requisicao'])
            response.raise_for_status()
            
            with zipfile.ZipFile(io.BytesIO(response.content)) as z:
                nome_csv_dre = f"dfp_cia_aberta_DRE_con_{ano}.csv"
                nome_csv_bpa = f"dfp_cia_aberta_BPA_con_{ano}.csv"
                
                df_receita_filtrada = pd.DataFrame()
                df_ativo_filtrado = pd.DataFrame()
                
                if nome_csv_dre in z.namelist():
                    with z.open(nome_csv_dre) as f:
                        df_dre = pd.read_csv(f, sep=';', encoding='latin1')
                        df_receita_filtrada = df_dre[
                            (df_dre['CD_CVM'].isin(empresas_cvm)) & 
                            (df_dre['CD_CONTA'] == '3.01') & 
                            (df_dre['ORDEM_EXERC'] == 'ÚLTIMO')
                        ].copy()
                        df_receita_filtrada = df_receita_filtrada[['CD_CVM', 'VL_CONTA']].rename(columns={'VL_CONTA': 'RECEITA_LIQUIDA'})
                
                if nome_csv_bpa in z.namelist():
                    with z.open(nome_csv_bpa) as f:
                        df_bpa = pd.read_csv(f, sep=';', encoding='latin1')
                        df_ativo_filtrado = df_bpa[
                            (df_bpa['CD_CVM'].isin(empresas_cvm)) & 
                            (df_bpa['CD_CONTA'] == '1') & 
                            (df_bpa['ORDEM_EXERC'] == 'ÚLTIMO')
                        ].copy()
                        df_ativo_filtrado = df_ativo_filtrado[['CD_CVM', 'VL_CONTA']].rename(columns={'VL_CONTA': 'ATIVO_TOTAL'})
                
                if not df_receita_filtrada.empty or not df_ativo_filtrado.empty:
                    df_ano_fin = pd.merge(df_ativo_filtrado, df_receita_filtrada, on='CD_CVM', how='outer')
                    df_ano_fin['ANO_ARQUIVO'] = ano
                    df_ano_fin = df_ano_fin.drop_duplicates(subset=['CD_CVM', 'ANO_ARQUIVO'], keep='last')
                    df_ano_fin.to_csv(arquivo_checkpoint, index=False, sep=';', encoding='latin1')
                    df_financas_consolidado = pd.concat([df_financas_consolidado, df_ano_fin], ignore_axis=True)
                    logging.info(f"Sucesso! Finanças de {len(df_ano_fin)} empresas extraídas para {ano}.")
                else:
                    logging.warning(f"Aviso: Dados não encontrados nos arquivos da DFP de {ano}.")
                    
        except Exception as e:
            logging.error(f"Erro crítico ao processar DFP de {ano}: {e}")
            
    return df_financas_consolidado

def coletar_fre_cvm(config, empresas_cvm, df_financas, session):
    anos = config['anos_analise']
    diretorio_saida = config['diretorio_base_fre']
    df_consolidado = pd.DataFrame()
    
    logging.info("Iniciando a extração de índices dos Formulários (FRE)...")
    
    for ano in anos:
        arquivo_checkpoint = os.path.join(diretorio_saida, f"fre_filtrado_{ano}.csv")
        
        if os.path.exists(arquivo_checkpoint):
            logging.info(f"[PULANDO FRE] Dados de {ano} já no disco. Carregando checkpoint...")
            df_filtrado = pd.read_csv(arquivo_checkpoint, sep=';', encoding='latin1')
            df_consolidado = pd.concat([df_consolidado, df_filtrado], ignore_axis=True)
            continue 
            
        logging.info(f"[INICIANDO FRE] Baixando base do ano {ano}...")
        url_fre = f"http://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/FRE/DADOS/fre_cia_aberta_{ano}.zip"
        
        try:
            response = session.get(url_fre, stream=True, timeout=config['timeout_requisicao'])
            response.raise_for_status() 
            
            with zipfile.ZipFile(io.BytesIO(response.content)) as z:
                nome_csv = f"fre_cia_aberta_{ano}.csv"
                with z.open(nome_csv) as f:
                    df_ano = pd.read_csv(f, sep=';', encoding='latin1')
                    df_filtrado = df_ano[df_ano['CD_CVM'].isin(empresas_cvm)].copy()
                    df_filtrado['ANO_ARQUIVO'] = ano 
                    
                    df_filtrado.to_csv(arquivo_checkpoint, index=False, sep=';', encoding='latin1')
                    df_consolidado = pd.concat([df_consolidado, df_filtrado], ignore_axis=True)
                    
            logging.info(f"Sucesso! {len(df_filtrado)} formulários identificados para {ano}.")
        except Exception as e:
            logging.error(f"Erro crítico ao processar FRE de {ano}: {e}")
            
    if not df_consolidado.empty:
        if not df_financas.empty:
            df_consolidado = pd.merge(df_consolidado, df_financas, on=['CD_CVM', 'ANO_ARQUIVO'], how='left')
            
        df_consolidado['DATA_EXTRACAO'] = pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S')
        
        caminho_csv_final = os.path.join(diretorio_saida, "links_fre_amostra_completa.csv")
        df_consolidado.to_csv(caminho_csv_final, index=False, sep=';', encoding='latin1')
        logging.info(f"CSV unificado (FRE + FINANÇAS + TIMESTAMP) salvo em: {caminho_csv_final}")
    
    return df_consolidado

def worker_baixar_html(row, config, session):
    cd_cvm = int(row['CD_CVM'])
    ano_referencia = str(row['DT_REFER'])[:4] 
    versao = int(row['VERSAO'])
    link = row['LINK_DOC']
    
    nome_arquivo = f"FRE_{cd_cvm}_{ano_referencia}_V{versao}.html"
    caminho_arquivo = os.path.join(config['diretorio_docs_html'], nome_arquivo)
    caminho_arquivo_tmp = caminho_arquivo + ".tmp"
    
    resultado = {
        'status': None, 'arquivo': nome_arquivo, 'cd_cvm': cd_cvm, 'hash': None, 'erro': None
    }
    
    if os.path.exists(caminho_arquivo):
        if os.path.getsize(caminho_arquivo) > 1024:
            resultado['status'] = 'PULADO'
            resultado['hash'] = calcular_md5(caminho_arquivo)
            return resultado
        else:
            os.remove(caminho_arquivo) 
            
    try:
        time.sleep(config['pausa_rate_limit_segundos']) 
        resposta = session.get(link, timeout=config['timeout_requisicao'])
        resposta.raise_for_status()
        
        with open(caminho_arquivo_tmp, 'w', encoding='utf-8') as f_out:
            f_out.write(resposta.text)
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

def orquestrar_download_paralelo(df_links, populacao_cvm_original, config, session):
    diretorio_docs = config['diretorio_docs_html']
    caminho_marcador = os.path.join(diretorio_docs, "_DOWNLOAD_COMPLETO.txt")
    caminho_hashes = os.path.join(diretorio_docs, "hashes_documentos_fre.csv")
    caminho_atrito = os.path.join(diretorio_docs, "empresas_excluidas_da_amostra.csv")
    
    if os.path.exists(caminho_marcador):
        logging.info(f"[AVISO] Marcador '{caminho_marcador}' encontrado. O Download paralelo já foi concluído.")
        return True
        
    logging.info(f"Iniciando Download Paralelo utilizando {config['max_workers_threads']} threads...")
    
    df_validos = df_links.dropna(subset=['LINK_DOC']).copy()
    total_docs = len(df_validos)
    
    sucessos, pulados, erros = 0, 0, 0
    lista_hashes = []
    empresas_com_sucesso = set()

    with concurrent.futures.ThreadPoolExecutor(max_workers=config['max_workers_threads']) as executor:
        futures = {executor.submit(worker_baixar_html, row, config, session): row for index, row in df_validos.iterrows()}
        
        for future in concurrent.futures.as_completed(futures):
            res = future.result()
            progresso_atual = sucessos + pulados + erros + 1
            
            if res['status'] == 'PULADO':
                pulados += 1
                empresas_com_sucesso.add(res['cd_cvm'])
                lista_hashes.append({'ARQUIVO': res['arquivo'], 'MD5': res['hash']})
                logging.info(f"[{progresso_atual}/{total_docs}] PULADO (Integro): {res['arquivo']}")
                
            elif res['status'] == 'SUCESSO':
                sucessos += 1
                empresas_com_sucesso.add(res['cd_cvm'])
                lista_hashes.append({'ARQUIVO': res['arquivo'], 'MD5': res['hash']})
                logging.info(f"[{progresso_atual}/{total_docs}] DOWNLOAD OK: {res['arquivo']}")
                
            elif res['status'] == 'ERRO':
                erros += 1
                logging.error(f"[{progresso_atual}/{total_docs}] ERRO ao baixar {res['arquivo']}: {res['erro']}")

    if lista_hashes:
        df_hashes = pd.DataFrame(lista_hashes)
        df_hashes.to_csv(caminho_hashes, index=False, sep=';', encoding='latin1')
        logging.info(f"Arquivo de auditoria de integridade (Hashes) salvo em: {caminho_hashes}")

    populacao_set = set(populacao_cvm_original)
    empresas_perdidas = populacao_set - empresas_com_sucesso
    
    if empresas_perdidas:
        df_perdidas = pd.DataFrame({'CD_CVM_FALTANTE': list(empresas_perdidas)})
        df_perdidas.to_csv(caminho_atrito, index=False, sep=';')
        logging.warning(f"Relatório de Atrito gerado: {len(empresas_perdidas)} empresas excluídas da amostra. Salvo em: {caminho_atrito}")
            
    logging.info("==========================================")
    logging.info("RESUMO DO PROCESSO PARALELO DE DOWNLOAD:")
    logging.info(f"Baixados agora: {sucessos} | Já existiam: {pulados} | Erros: {erros}")
    
    if erros == 0:
        with open(caminho_marcador, 'w', encoding='utf-8') as f_marcador:
            f_marcador.write(f"Concluído com sucesso em {pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S')} com {config['max_workers_threads']} threads.")
        logging.info(f"Arquivo marcador gerado: {caminho_marcador}")
    else:
        logging.warning("[ALERTA] Ocorreram erros de rede. O marcador NÃO foi gerado.")
    logging.info("==========================================")
    
    return erros == 0

# ==========================================
# EXECUÇÃO DO SCRIPT
# ==========================================
if __name__ == "__main__":
    configuracao = preparar_ambiente()
    sessao_http = criar_sessao_resiliente()
    
    todos_codigos_cvm = obter_codigos_cvm_filtrados(configuracao)
    
    if todos_codigos_cvm:
        df_financas = coletar_dados_financeiros_cvm(configuracao, todos_codigos_cvm, sessao_http)
        base_dados = coletar_fre_cvm(configuracao, todos_codigos_cvm, df_financas, sessao_http)
        
        if not base_dados.empty:
            orquestrar_download_paralelo(base_dados, todos_codigos_cvm, configuracao, sessao_http)
    else:
        logging.error("A extração foi interrompida pois a lista populacional estava vazia.")