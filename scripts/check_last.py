

import os
import sys
import redis

def main():
    # Configuración 
    REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    MATCH     = os.getenv("LAST_MATCH", "last:*") 
    COUNT     = int(os.getenv("LAST_COUNT", "10")) 
    VEHICLE_ID= os.getenv("CHECK_VEHICLE_ID", "") 

    r = redis.from_url(REDIS_URL, decode_responses=True)

    #para recibir un VEHICLE_ID como argumento esto solo en face de prueba
    if len(sys.argv) > 1:
        VEHICLE_ID = sys.argv[1]

    print(f"[check_last] REDIS_URL={REDIS_URL}")

    # Si se especificó vehicle_id, muestra solo esa hash
    if VEHICLE_ID:
        key = f"last:{VEHICLE_ID}"
        data = r.hgetall(key)
        if data:
            print(f"\nHGETALL {key}:")
            for k, v in data.items():
                print(f"  {k}: {v}")
        else:
            print(f"\n{key} no existe o está vacío.")
        return

    cursor = 0
    found = []
    print(f"\nSCAN pattern='{MATCH}' COUNT={COUNT}")
    while True:
        cursor, keys = r.scan(cursor=cursor, match=MATCH, count=COUNT)
        found.extend(keys)
        if cursor == 0 or len(found) >= COUNT:
            break

    if not found:
        print("\nNo se encontraron claves con patrón 'last:*'.")
        return

    print(f"\nSe encontraron {len(found)} claves (mostrando hasta {COUNT}):")
    for i, k in enumerate(found[:COUNT], start=1):
        print(f"  {i}. {k}")

    # Muestra el contenido de la primera clave como ejemplo
    first_key = found[0]
    data = r.hgetall(first_key)
    print(f"\nHGETALL {first_key}:")
    for k, v in data.items():
        print(f"  {k}: {v}")

if __name__ == "__main__":
    main()
