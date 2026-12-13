import json
import os
from pathlib import Path
from uuid import UUID
from prefect import flow, task, get_run_logger
from prefect.cache_policies import NO_CACHE
from flows.core import pasta_run, gravar_json, decidir

@task(name='ler-coleta-aprovada', cache_policy=NO_CACHE)
def ler_coleta(origem):
    run_id=str(UUID(origem.removeprefix('prefect.flow-run.')))
    idx=Path(os.getenv('AUDIT_DIR','data'))/'index'/f'{run_id}.json'
    referencia=json.loads(idx.read_text(encoding='utf-8'))['data']
    path=pasta_run(referencia,run_id)
    payload=json.loads((path/'coleta.json').read_text(encoding='utf-8'))
    if not payload['aprovado']: raise RuntimeError('Coleta reprovada: nenhuma decisão autorizada')
    return path,payload

@task(name='calcular-decisoes', cache_policy=NO_CACHE)
def calcular(payload):
    log=get_run_logger()
    lookup={m['chave']:m for m in payload['municipios']}
    decisoes=[decidir(a,lookup[a['chave']]) for a in payload['apolices']]
    for d in decisoes:
        log.info('%s | %s | %s | R$ %.2f',d['id_apolice'],d['municipio'],d['decisao'].upper(),d['indenizacao'])
    return decisoes

@task(name='persistir-decisoes', cache_policy=NO_CACHE)
def persistir(path,payload,decisoes):
    groups={k:[d for d in decisoes if d['decisao']==k] for k in ('indenizacao','alerta','conferencia_manual','sem_acao')}
    gravar_json(path/'decisoes.json',dict(data=payload['data'],coleta_run_id=payload['run_id'],totais={k:len(v) for k,v in groups.items()},decisoes=groups))
    get_run_logger().info('Resultado gravado em %s; totais: %s',path/'decisoes.json',{k:len(v) for k,v in groups.items()})

@flow(name='indenizacao-climatica')
def indenizacao(origem: str):
    path,payload=ler_coleta(origem)
    decisoes=calcular(payload)
    persistir(path,payload,decisoes)
