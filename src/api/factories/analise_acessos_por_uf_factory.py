from api.repositories.analise_acessos_por_uf_repository import AnaliseAcessosPorUfRepository
from api.use_cases.analise_acessos_por_uf_use_case import AnaliseAcessosPorUfUseCase

def analise_acessos_por_uf_use_case_factory():
    repository = AnaliseAcessosPorUfRepository()
    return AnaliseAcessosPorUfUseCase(repository)
