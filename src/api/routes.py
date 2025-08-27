from flask import Blueprint
from api.controllers.acessos_banda_larga_controller import AcessosBandaLargaController
from api.controllers.analise_acessos_por_regiao_controller import AnaliseAcessosPorRegiaoController
from api.controllers.analise_acessos_por_uf_controller import AnaliseAcessosPorUfController
from api.controllers.analise_evolucao_tecnologia_controller import AnaliseEvolucaoTecnologiaController
from api.controllers.auth_controller import AuthController
from api.auth import token_required

api_bp = Blueprint('api', __name__)

# Instanciando os controllers
auth_controller = AuthController()
acessos_banda_larga_controller = AcessosBandaLargaController()
analise_acessos_por_regiao_controller = AnaliseAcessosPorRegiaoController()
analise_acessos_por_uf_controller = AnaliseAcessosPorUfController()
analise_evolucao_tecnologia_controller = AnaliseEvolucaoTecnologiaController()

# Rotas
api_bp.route('/login', methods=['POST'], endpoint='login')(auth_controller.login)

@api_bp.route('/acessos-banda-larga', methods=['GET'], endpoint='acessos_banda_larga')
@token_required
def get_acessos_banda_larga():
    return acessos_banda_larga_controller.get_all()

@api_bp.route('/analise/acessos-por-regiao', methods=['GET'], endpoint='analise_acessos_por_regiao')
@token_required
def get_analise_acessos_por_regiao():
    return analise_acessos_por_regiao_controller.get_all()

@api_bp.route('/analise/acessos-por-uf', methods=['GET'], endpoint='analise_acessos_por_uf')
@token_required
def get_analise_acessos_por_uf():
    return analise_acessos_por_uf_controller.get_all()

@api_bp.route('/analise/evolucao-tecnologia', methods=['GET'], endpoint='analise_evolucao_tecnologia')
@token_required
def get_analise_evolucao_tecnologia():
    return analise_evolucao_tecnologia_controller.get_all()
