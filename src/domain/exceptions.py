class DomainError(Exception):
    """Excepción base del dominio."""


class SchemaConfigurationError(DomainError):
    """La configuración del schema no es válida."""


class DataCastingError(DomainError):
    """No fue posible convertir un dato al tipo definido para el Lake."""
    
class NonDataEvent(Exception):
    """Evento de DMS que no representa un cambio de datos."""