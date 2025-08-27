from api.repositories.analise_acessos_por_regiao_repository import AnaliseAcessosPorRegiaoRepository
from api.use_cases.analise_acessos_por_regiao_use_case import AnaliseAcessosPorRegiaoUseCase

def analise_acessos_por_regiao_use_case_factory():
    repository = AnaliseAcessosPorRegiaoRepository()
    return AnaliseAcessosPorRegiaoUseCase(repository)
