"""Registra deployments e trigger ligado ao ID real do deployment de coleta."""
import asyncio
import json
import subprocess
import time
from prefect.client.orchestration import get_client


def cli(*args):
    subprocess.run(['prefect',*args],check=True)

async def deployment_id():
    async with get_client() as client:
        deployment=await client.read_deployment_by_name('coleta-climatica/diaria')
        return str(deployment.id)

if __name__=='__main__':
    for _ in range(30):
        if subprocess.run(['prefect','work-pool','inspect','calango-pool'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode == 0:
            break
        time.sleep(2)
    else:
        raise SystemExit('Work pool não encontrado; confira os logs dos workers.')
    cli('deploy','--name','diaria')
    source=asyncio.run(deployment_id())
    trigger=dict(name='coleta-concluida-dispara-indenizacao',enabled=True,match={'prefect.resource.id':'prefect.flow-run.*'},match_related={'prefect.resource.id':f'prefect.deployment.{source}','prefect.resource.role':'deployment'},expect=['prefect.flow-run.Completed'],parameters={'origem':'{{ event.resource.id }}'})
    cli('deploy','--name','apos-coleta','--trigger',json.dumps(trigger))
