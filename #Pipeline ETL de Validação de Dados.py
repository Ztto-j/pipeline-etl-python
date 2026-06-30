# ==============================================================================
# PROJETO: Pipeline ETL de Validação de Dados Financeiros
# OBJETIVO: Extrair, limpar, transformar e carregar dados simulados de transações.
# ==============================================================================

# 1. EXTRAÇÃO (Extract) - Os Dados Brutos

# Esta lista de dicionários simula os dados "sujos" extraídos de várias fontes.
# Contém duplicidades, erros de digitação (string em vez de número) e valores inválidos.
lote_transacoes = [
    {"id": 101, "tipo": "cartao", "valor": 250.0},
    {"id": 102, "tipo": "cripto", "valor": "150.50"}, # Valor em formato de texto (string)
    {"id": 103, "tipo": "cartao", "valor": "erro_sistema"}, # Erro grave que não pode ser convertido
    {"id": 101, "tipo": "cartao", "valor": 250.0}, # Transação duplicada (ID 101 já existe)
    {"id": 104, "tipo": "cartao", "valor": -50.0}, # Valor negativo (inválido para o negócio)
    {"id": 105, "tipo": "cripto", "valor": 3000.0}
]

# ------------------------------------------------------------------------------
# 2. MODELAGEM DE DADOS (Classes e Herança em OOP)
# ------------------------------------------------------------------------------
class Transacao:
    """Classe base que define o molde padrão para qualquer transação."""
    def __init__(self, id, tipo, valor):
        self.id = id
        self.tipo = tipo
        self.valor = valor

class TransacaoCartao(Transacao):
    """
    Classe filha para transações com cartão.
    Herda os atributos da classe pai (Transacao) automaticamente.
    """
    def calcular_valor_liquido(self):
        # Aplica a regra de negócio: desconta 5% de taxa (multiplicando por 0.95)
        return self.valor * 0.95
    
class TransacaoCripto(Transacao):
    """
    Classe filha para transações com criptomoedas.
    Herda os atributos da classe pai (Transacao) automaticamente.
    """
    def calcular_valor_liquido(self):
        # Aplica a regra de negócio: desconta 2% de taxa (multiplicando por 0.98)
        return self.valor * 0.98
    
# ------------------------------------------------------------------------------
# 3. O MOTOR ETL (Pipeline)
# ------------------------------------------------------------------------------
class PipelineETL:
    """Motor responsável por processar e higienizar os lotes de dados."""
    def __init__(self):
        # Usamos um Set (Conjunto) para garantir que não haverá IDs repetidos.
        # Declarado aqui com 'self.' para que cada pipeline tenha o seu próprio estado.
        self.ids_processados = set()
        
        # Lista onde guardaremos os objetos finais limpos e validados.
        self.transacoes_validas = []

    def processar_lote(self, lista_transacoes):
        """Método que varre os dados sujos e aplica o funil de limpeza."""
        for transacoes in lista_transacoes:
            
            # PASSO A: Filtro de Duplicados
            # Se o ID já existir na nossa "caixa" de controlo, ignoramos a transação.
            if transacoes['id'] in self.ids_processados:
                print(f"Aviso: ID {transacoes['id']} em duplicidade.")
                continue # Pula para o próximo item do loop
            else:
                # Se for um ID novo, registamos no conjunto para memória futura.
                self.ids_processados.add(transacoes['id'])
            
            # PASSO B: Filtro de Tipos e Erros (Tratamento de Exceções)
            # Tenta converter o valor para decimal (float). Se o dado for lixo (ex: texto), não quebra o sistema.
            try:
                valor_convertido = float(transacoes['valor'])
            except ValueError:
                print('Aviso: Valor corrompido, transação ignorada.')
                continue # Pula para o próximo item do loop
            
            # PASSO C: Regra de Negócio (Valores Inválidos)
            # Bloqueia transações com valores negativos ou zerados.
            if valor_convertido <= 0:
                print('Aviso: Valor negativo, transação rejeitada.')
                continue # Pula para o próximo item do loop
            
            # PASSO D: Criação dos Objetos (Carga / Load)
            # Neste ponto, sabemos que o dado é único, é numérico e é positivo.
            # Instanciamos o objeto correto consoante o tipo da transação.
            if transacoes['tipo'] == 'cartao':
                nova_transacao = TransacaoCartao(transacoes['id'], transacoes['tipo'], valor_convertido)
                self.transacoes_validas.append(nova_transacao)
            
            elif transacoes['tipo'] == 'cripto':
                nova_transacao = TransacaoCripto(transacoes['id'], transacoes['tipo'], valor_convertido)
                self.transacoes_validas.append(nova_transacao)

    def obter_dados_limpos(self):
        """
        Método final do ETL.
        Converte a lista mutável numa Tupla imutável para garantir a segurança dos dados gerados.
        """
        self.transacoes_validas = tuple(self.transacoes_validas)
        return self.transacoes_validas

# 4. EXECUÇÃO DO PROGRAMA

# 4.1 Instanciar o motor do ETL (o objeto)
meu_pipeline = PipelineETL()

# 4.2 Executar o método de processamento passando a lista de dados sujos
meu_pipeline.processar_lote(lote_transacoes)

# 4.3 Obter a tupla final e segura com os objetos validados
dados_finais = meu_pipeline.obter_dados_limpos()

# 4.4 Exibir o relatório de validação no terminal
print("\n--- Relatório Final ---")
print("IDs Processados com Sucesso:", meu_pipeline.ids_processados)
print("Tupla de Objetos Seguros:", dados_finais)