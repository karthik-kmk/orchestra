from orchestra_common.config import Broker, Database, Storage, Host


class Settings(Broker, Database, Storage):
    cache_host: Host
