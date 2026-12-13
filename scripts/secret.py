from getpass import getpass
from prefect.blocks.system import Secret

if __name__=='__main__':
    key=getpass('API key OpenWeatherMap (entrada oculta): ').strip()
    if not key: raise SystemExit('Chave vazia; nada alterado.')
    Secret(value=key).save('openweathermap-api-key',overwrite=True)
    print('Secret Block atualizado; valor não exibido.')
