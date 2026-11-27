// ======================================================
// ATUALIZAÇÃO DE INVENTÁRIO POR TIPO
// ======================================================

document.addEventListener("DOMContentLoaded", () => {

    // ==================================================
    // ELEMENTOS
    // ==================================================

    const arquivoInput = document.getElementById("arquivoPickingEmergencial");
    const nomeArquivo = document.getElementById("nomeArquivoPickingEmergencial");

    const btnAnalisar = document.getElementById("btnAnalisarPickingEmergencial");
    const btnAtualizar = document.getElementById("btnAtualizarPickingEmergencial");

    const resultado = document.getElementById("resultadoPickingEmergencial");

    const statusAnalise = document.getElementById("statusAnalisePickingEmergencial");

    const totalRegistros = document.getElementById("totalRegistrosPickingEmergencial");
    const totalPNs = document.getElementById("totalPNsPickingEmergencial");
    const totalErros = document.getElementById("totalErrosPickingEmergencial");
    const totalNaoEncontrados = document.getElementById("totalNaoEncontradosPickingEmergencial");
    const totalMultiplasPosicoes = document.getElementById("totalMultiplasPosicoesPickingEmergencial");

    const mensagemAnalise = document.getElementById("mensagemAnalisePickingEmergencial");

    const areaConfirmar = document.getElementById("areaConfirmarPickingEmergencial");

    const tabelaRegistros = document.getElementById("tabelaRegistrosPickingEmergencial");
    const tabelaNaoEncontrados = document.getElementById("tabelaNaoEncontradosPickingEmergencial");
    const tabelaMultiplasPosicoes = document.getElementById("tabelaMultiplasPosicoesPickingEmergencial");

    const loading = document.getElementById("loadingPickingEmergencial");
    const textoLoading = document.getElementById("textoLoadingPickingEmergencial");

    const mensagemFinal = document.getElementById("mensagemFinalPickingEmergencial");

    const areaRegistrosIdentificados = document.getElementById(
        "areaRegistrosIdentificadosPicking"
    );

    // ==================================================
    // CONFIGURAÇÕES
    // ==================================================

    const API_URL = "/inventario";

    const TIPOS_ATUALIZACAO = {
        retira: {
            nome: "Retira",
            campo: "just_retira"
        },

        sobrante: {
            nome: "Sobrante",
            campo: "sobrante_reclamacao_cliente"
        },

        emergencial: {
            nome: "Emergencial",
            campo: "just_emergencial"
        },

        fiscal: {
            nome: "Fiscal",
            campo: "just_fiscal_sem_grn1"
        }
    };

    let tokenImportacao = null;
    let arquivoSelecionado = null;
    let dadosAnalise = null;
    let tipoSelecionado = null;

    // ==================================================
    // VALIDAÇÃO DOS ELEMENTOS
    // ==================================================

    const elementosObrigatorios = [
        arquivoInput,
        nomeArquivo,
        btnAnalisar,
        btnAtualizar,
        resultado,
        statusAnalise,
        totalRegistros,
        totalPNs,
        totalErros,
        totalNaoEncontrados,
        totalMultiplasPosicoes,
        mensagemAnalise,
        areaConfirmar,
        tabelaRegistros,
        tabelaNaoEncontrados,
        tabelaMultiplasPosicoes,
        loading,
        textoLoading,
        mensagemFinal,
        areaRegistrosIdentificados
    ];

    if (elementosObrigatorios.some(elemento => !elemento)) {

        console.error(
            "[ATUALIZAÇÃO INVENTÁRIO] Verifique os IDs do HTML."
        );

        return;
    }

    // ==================================================
    // TABELA DINÂMICA DE ERROS E AVISOS
    // ==================================================

    const areaErros = document.createElement("section");

    areaErros.id = "areaErrosDetalhadosPicking";

    areaErros.hidden = true;

    areaErros.innerHTML = `
        <div class="mt-4">

            <h4>
                Inconsistências e avisos
            </h4>

            <p>
                Confira os registros abaixo e os respectivos
                motivos das inconsistências.
            </p>

            <div class="table-responsive">

                <table class="table table-bordered table-striped">

                    <thead>
                        <tr>
                            <th>Linha</th>
                            <th>PN</th>
                            <th>Quantidade</th>
                            <th>Classificação / Motivo</th>
                        </tr>
                    </thead>

                    <tbody id="corpoErrosDetalhadosPicking">
                    </tbody>

                </table>

            </div>

        </div>
    `;

    resultado.prepend(areaErros);

    const corpoErros = document.getElementById(
        "corpoErrosDetalhadosPicking"
    );

    // ==================================================
    // UTILITÁRIOS
    // ==================================================

    function formatarNumero(valor) {

        const numero = Number(valor ?? 0);

        if (!Number.isFinite(numero)) {
            return "0";
        }

        return numero.toLocaleString("pt-BR", {
            maximumFractionDigits: 6
        });
    }

    function obterTipoSelecionado() {

        const radio = document.querySelector(
            'input[name="tipoAtualizacaoPicking"]:checked'
        );

        return radio?.value || null;
    }

    function obterConfiguracaoTipo() {

        const tipo = obterTipoSelecionado();

        if (!tipo || !TIPOS_ATUALIZACAO[tipo]) {
            return null;
        }

        return {
            identificador: tipo,
            ...TIPOS_ATUALIZACAO[tipo]
        };
    }

    function mostrarLoading(mensagem) {

        loading.hidden = false;

        textoLoading.textContent = mensagem;

        btnAnalisar.disabled = true;
        btnAtualizar.disabled = true;
    }

    function ocultarLoading() {

        loading.hidden = true;

        btnAnalisar.disabled =
            !arquivoSelecionado || !obterTipoSelecionado();

        btnAtualizar.disabled = !tokenImportacao;
    }

    function mostrarMensagem(elemento, mensagem, tipo = "") {

        elemento.textContent = mensagem;

        elemento.className = tipo
            ? `mensagem ${tipo}`
            : "mensagem";

        elemento.hidden = false;
    }

    function limparTabela(tabela) {

        tabela.innerHTML = "";
    }

    function criarCelula(texto) {

        const td = document.createElement("td");

        td.textContent = texto ?? "";

        return td;
    }

    function limparResultado() {

        tokenImportacao = null;
        dadosAnalise = null;

        resultado.hidden = true;

        areaConfirmar.hidden = true;

        // Mantém a seção de registros identificados oculta.
        areaRegistrosIdentificados.hidden = true;

        mensagemAnalise.hidden = true;

        mensagemFinal.hidden = true;

        areaErros.hidden = true;

        corpoErros.innerHTML = "";

        statusAnalise.textContent = "Aguardando análise";
        statusAnalise.className = "status-badge";

        totalRegistros.textContent = "0";
        totalPNs.textContent = "0";
        totalErros.textContent = "0";
        totalNaoEncontrados.textContent = "0";
        totalMultiplasPosicoes.textContent = "0";

        limparTabela(tabelaRegistros);
        limparTabela(tabelaNaoEncontrados);
        limparTabela(tabelaMultiplasPosicoes);

        btnAtualizar.disabled = true;
    }

    async function obterErro(response) {

        try {

            const dados = await response.json();

            if (typeof dados.detail === "string") {
                return dados.detail;
            }

            if (dados.detail) {
                return JSON.stringify(dados.detail);
            }

            if (dados.mensagem) {
                return dados.mensagem;
            }

            return "Não foi possível concluir a operação.";

        } catch {

            return "Erro de comunicação com o servidor.";
        }
    }

    // ==================================================
    // RENDERIZAÇÃO DOS REGISTROS VÁLIDOS
    // ==================================================

    function renderizarRegistros(registros = []) {

        limparTabela(tabelaRegistros);

        registros.forEach(registro => {

            const tr = document.createElement("tr");

            tr.appendChild(
                criarCelula(registro.pn)
            );

            tr.appendChild(
                criarCelula(formatarNumero(registro.quantidade))
            );

            tr.appendChild(
                criarCelula(
                    formatarNumero(registro.ocorrencias_inventario)
                )
            );

            tabelaRegistros.appendChild(tr);
        });
    }

    // ==================================================
    // IDENTIFICAR AVISO OU ERRO
    // ==================================================

    function ehAviso(registro) {

        const mensagem = String(
            registro.erro ||
            registro.aviso ||
            registro.mensagem ||
            ""
        ).toLowerCase();

        return (
            mensagem.includes("não encontrado") ||
            mensagem.includes("nao encontrado")
        );
    }

    // ==================================================
    // RENDERIZAÇÃO DOS ERROS E AVISOS
    // ==================================================

    function renderizarErros(erros = []) {

        corpoErros.innerHTML = "";

        if (!erros.length) {

            areaErros.hidden = true;

            return;
        }

        areaErros.hidden = false;

        erros.forEach(registro => {

            const tr = document.createElement("tr");

            tr.appendChild(
                criarCelula(registro.linha ?? "-")
            );

            tr.appendChild(
                criarCelula(registro.pn || "-")
            );

            tr.appendChild(
                criarCelula(registro.quantidade ?? "-")
            );

            const tdErro = document.createElement("td");

            const mensagem =
                registro.erro ||
                registro.aviso ||
                registro.mensagem ||
                "Inconsistência não identificada.";

            const aviso = ehAviso(registro);

            const badge = document.createElement("span");

            badge.className = aviso
                ? "badge bg-warning text-dark me-2"
                : "badge bg-danger me-2";

            badge.textContent = aviso
                ? "Aviso"
                : "Erro";

            tdErro.appendChild(badge);

            tdErro.appendChild(
                document.createTextNode(mensagem)
            );

            tdErro.className = aviso
                ? "text-warning"
                : "text-danger";

            tr.appendChild(tdErro);

            corpoErros.appendChild(tr);
        });
    }

    // ==================================================
    // UNIR ERROS E AVISOS SEM DUPLICIDADE
    // ==================================================

    function obterInconsistencias(dados) {

        const erros = Array.isArray(dados.erros)
            ? dados.erros
            : [];

        const avisos = Array.isArray(dados.avisos)
            ? dados.avisos
            : [];

        const inconsistencias = [
            ...erros,
            ...avisos
        ];

        return inconsistencias.filter(
            (item, indice, lista) => {

                return lista.findIndex(outro => {

                    return (
                        String(outro.linha ?? "") ===
                        String(item.linha ?? "") &&

                        String(outro.pn ?? "") ===
                        String(item.pn ?? "") &&

                        String(outro.quantidade ?? "") ===
                        String(item.quantidade ?? "") &&

                        String(
                            outro.erro ||
                            outro.aviso ||
                            outro.mensagem ||
                            ""
                        ) ===
                        String(
                            item.erro ||
                            item.aviso ||
                            item.mensagem ||
                            ""
                        )
                    );

                }) === indice;
            }
        );
    }

    // ==================================================
    // RENDERIZAÇÃO DOS PNs NÃO ENCONTRADOS
    // ==================================================

    function renderizarNaoEncontrados(registros = []) {

        limparTabela(tabelaNaoEncontrados);

        if (!Array.isArray(registros)) {
            return;
        }

        const pnsEncontrados = [];

        registros.forEach(item => {

            let pn = "";
            let linha = "";
            let motivo = "";

            if (typeof item === "string") {

                pn = item;

            } else if (item && typeof item === "object") {

                pn =
                    item.pn ||
                    item.PN ||
                    item.part_number ||
                    item.numero_peca ||
                    "";

                linha = item.linha ?? "";

                motivo =
                    item.erro ||
                    item.aviso ||
                    item.mensagem ||
                    item.motivo ||
                    "PN não encontrado no inventário.";

            }

            if (!pn) {
                return;
            }

            // Evita apresentar o mesmo PN repetidamente.
            const existe = pnsEncontrados.some(
                registro => String(registro.pn) === String(pn)
            );

            if (!existe) {

                pnsEncontrados.push({
                    pn,
                    linha,
                    motivo
                });

            }

        });

        pnsEncontrados.forEach(registro => {

            const tr = document.createElement("tr");

            tr.appendChild(criarCelula(registro.pn));

            tr.appendChild(criarCelula(registro.linha));

            tr.appendChild(criarCelula(registro.motivo));

            tabelaNaoEncontrados.appendChild(tr);

        });

        console.log(
            "[PICKING] PNs não encontrados renderizados:",
            pnsEncontrados
        );
    }

    function renderizarMultiplasPosicoes(registros = []) {

        limparTabela(tabelaMultiplasPosicoes);

        registros.forEach(registro => {

            const tr = document.createElement("tr");

            tr.appendChild(
                criarCelula(registro.pn)
            );

            tr.appendChild(
                criarCelula(
                    formatarNumero(registro.posicoes_encontradas)
                )
            );

            tr.appendChild(
                criarCelula(
                    formatarNumero(registro.quantidade)
                )
            );

            tabelaMultiplasPosicoes.appendChild(tr);
        });
    }

    // ==================================================
    // SELEÇÃO DO ARQUIVO
    // ==================================================

    arquivoInput.addEventListener("change", () => {

        arquivoSelecionado = arquivoInput.files[0] || null;

        limparResultado();

        if (!arquivoSelecionado) {

            nomeArquivo.textContent = "Nenhum arquivo selecionado";

            btnAnalisar.disabled = true;

            return;
        }

        const extensao = arquivoSelecionado.name
            .split(".")
            .pop()
            .toLowerCase();

        if (extensao !== "xlsx") {

            arquivoSelecionado = null;

            arquivoInput.value = "";

            nomeArquivo.textContent =
                "Arquivo inválido. Selecione um Excel .xlsx";

            btnAnalisar.disabled = true;

            InventarioAlertas.aviso(
                "Arquivo inválido",
                "Selecione uma planilha Excel no formato .xlsx."
            );

            return;
        }

        nomeArquivo.textContent = arquivoSelecionado.name;

        btnAnalisar.disabled = !obterTipoSelecionado();

        InventarioAlertas.toast(
            "Planilha selecionada com sucesso!"
        );
    });

    // ==================================================
    // SELEÇÃO DO TIPO DE ATUALIZAÇÃO
    // ==================================================

    document.querySelectorAll(
        'input[name="tipoAtualizacaoPicking"]'
    ).forEach(radio => {

        radio.addEventListener("change", () => {

            limparResultado();

            tipoSelecionado = obterTipoSelecionado();

            btnAnalisar.disabled =
                !arquivoSelecionado || !tipoSelecionado;
        });
    });

    // ==================================================
    // ANALISAR PLANILHA
    // ==================================================

    btnAnalisar.addEventListener("click", async () => {

        if (!arquivoSelecionado) {
            return;
        }

        const configuracao = obterConfiguracaoTipo();

        if (!configuracao) {

            InventarioAlertas.aviso(
                "Tipo não selecionado",
                "Selecione o tipo de atualização antes de analisar."
            );

            return;
        }

        tipoSelecionado = configuracao.identificador;

        limparResultado();

        mostrarLoading(
            `Analisando planilha de ${configuracao.nome}...`
        );

        InventarioAlertas.loading(
            "Analisando planilha...",
            "Verificando PNs e agrupando as quantidades."
        );

        try {

            // ------------------------------------------
            // ENVIO DO EXCEL PARA ANÁLISE
            // ------------------------------------------

            const formData = new FormData();

            formData.append("arquivo", arquivoSelecionado);

            formData.append(
                "tipo_atualizacao",
                configuracao.identificador
            );

            const response = await fetch(
                `${API_URL}/analisar-atualizacao-por-tipo`,
                {
                    method: "POST",
                    body: formData
                }
            );

            if (!response.ok) {

                throw new Error(
                    await obterErro(response)
                );
            }

            const dados = await response.json();

            dadosAnalise = dados;

            const resumo = dados.resumo || {};

            // ------------------------------------------
            // RESUMO
            // ------------------------------------------

            totalRegistros.textContent =
                formatarNumero(resumo.total_registros);

            totalPNs.textContent =
                formatarNumero(resumo.total_pns);

            totalErros.textContent =
                formatarNumero(resumo.total_erros);

            totalNaoEncontrados.textContent =
                formatarNumero(resumo.pns_nao_encontrados);

            totalMultiplasPosicoes.textContent =
                formatarNumero(resumo.pns_multiplas_posicoes);

            // ------------------------------------------
            // TABELAS
            // ------------------------------------------

            // A função continua processando os registros,
            // mas a seção permanece oculta no HTML.

            renderizarRegistros(
                dados.registros || []
            );

            // Junta erros e avisos sem repetir registros.

            const inconsistencias = obterInconsistencias(dados);

            renderizarErros(inconsistencias);

            // Compatibilidade com respostas antigas.

            // ------------------------------------------
            // IDENTIFICAR PNs NÃO ENCONTRADOS
            // ------------------------------------------

            const registrosNaoEncontrados = [

                ...(Array.isArray(dados.nao_encontrados)
                    ? dados.nao_encontrados
                    : []),

                ...(Array.isArray(dados.avisos)
                    ? dados.avisos.filter(ehAviso)
                    : []),

                ...(Array.isArray(dados.erros)
                    ? dados.erros.filter(ehAviso)
                    : [])

            ];

            renderizarNaoEncontrados(registrosNaoEncontrados);

            renderizarMultiplasPosicoes(
                dados.multiplas_posicoes || []
            );

            resultado.hidden = false;

            // ------------------------------------------
            // IDENTIFICAÇÃO DOS ERROS BLOQUEANTES
            // ------------------------------------------

            const errosBloqueantes = Array.isArray(
                dados.erros_bloqueantes
            )
                ? dados.erros_bloqueantes
                : (
                    dados.status === "aprovado"
                        ? []
                        : (dados.erros || [])
                );

            const quantidadeNaoEncontrados = Number(
                resumo.pns_nao_encontrados || 0
            );

            const quantidadeValidos = Number(
                resumo.registros_validos || 0
            );

            // ------------------------------------------
            // STATUS DA ANÁLISE
            // ------------------------------------------

            if (
                dados.status === "aprovado" &&
                dados.token &&
                errosBloqueantes.length === 0
            ) {

                tokenImportacao = dados.token;

                // --------------------------------------
                // APROVADA COM AVISOS
                // --------------------------------------

                if (quantidadeNaoEncontrados > 0) {

                    statusAnalise.textContent =
                        "Aprovada com avisos";

                    statusAnalise.className =
                        "status-badge aviso";

                    mostrarMensagem(
                        mensagemAnalise,

                        `Análise aprovada com ${formatarNumero(quantidadeNaoEncontrados)} PN(s) não encontrado(s). Esses registros serão ignorados. Os ${formatarNumero(quantidadeValidos)} registros válidos poderão ser atualizados.`,

                        "aviso"
                    );

                } else {

                    // ----------------------------------
                    // APROVADA SEM AVISOS
                    // ----------------------------------

                    statusAnalise.textContent = "Aprovada";

                    statusAnalise.className =
                        "status-badge sucesso";

                    mostrarMensagem(
                        mensagemAnalise,

                        `Análise concluída! A planilha de ${configuracao.nome} está pronta para atualização.`,

                        "sucesso"
                    );
                }

                // --------------------------------------
                // LIBERAR ATUALIZAÇÃO
                // --------------------------------------

                areaConfirmar.hidden = false;

                btnAtualizar.disabled = false;

                InventarioAlertas.fechar();

                // --------------------------------------
                // SWEETALERT: SOMENTE RESUMO
                // --------------------------------------

                if (quantidadeNaoEncontrados > 0) {

                    await InventarioAlertas.aviso(
                        "Análise aprovada com avisos",

                        `${formatarNumero(resumo.total_registros)} registros analisados.\n\n` +
                        `${formatarNumero(quantidadeValidos)} PNs válidos.\n` +
                        `${formatarNumero(quantidadeNaoEncontrados)} PNs não encontrados.\n\n` +
                        "Os PNs não encontrados serão ignorados. " +
                        "Os demais poderão ser atualizados normalmente."
                    );

                } else {

                    await InventarioAlertas.sucesso(
                        "Análise concluída!",

                        `${formatarNumero(resumo.total_pns)} PNs identificados e prontos para atualização.`
                    );
                }

            } else {

                // --------------------------------------
                // ANÁLISE REPROVADA
                // --------------------------------------

                tokenImportacao = null;

                statusAnalise.textContent =
                    "Com inconsistências";

                statusAnalise.className =
                    "status-badge erro";

                mostrarMensagem(
                    mensagemAnalise,

                    "A planilha possui inconsistências bloqueantes. Confira a tabela de erros e corrija os registros antes de continuar.",

                    "erro"
                );

                areaConfirmar.hidden = true;

                btnAtualizar.disabled = true;

                InventarioAlertas.fechar();

                // Mensagem em texto puro para evitar
                // que as tags HTML apareçam literalmente.

                await InventarioAlertas.erro(
                    "Análise com inconsistências",

                    `Foram encontrados ${formatarNumero(errosBloqueantes.length)} erros bloqueantes.\n\n` +
                    "Consulte a tabela detalhada para identificar os registros."
                );
            }

        } catch (erro) {

            console.error(
                "[ATUALIZAÇÃO INVENTÁRIO] Erro na análise:",
                erro
            );

            tokenImportacao = null;

            InventarioAlertas.fechar();

            mostrarMensagem(
                mensagemFinal,
                erro.message,
                "erro"
            );

            await InventarioAlertas.erro(
                "Erro ao analisar planilha",
                erro.message
            );

        } finally {

            ocultarLoading();
        }
    });

    // ==================================================
    // EXECUTAR ATUALIZAÇÃO
    // ==================================================

    btnAtualizar.addEventListener("click", async () => {

        if (!tokenImportacao) {

            InventarioAlertas.aviso(
                "Análise necessária",
                "Realize a análise da planilha antes de atualizar."
            );

            return;
        }

        const configuracao = obterConfiguracaoTipo();

        if (!configuracao) {

            InventarioAlertas.aviso(
                "Tipo não identificado",
                "Selecione novamente o tipo de atualização."
            );

            return;
        }

        const tokenConfirmacao = tokenImportacao;

        const confirmar = await InventarioAlertas.confirmar({

            titulo: `Atualizar ${configuracao.nome}?`,

            mensagem:
                `Deseja realmente atualizar ${configuracao.nome}?\n\n` +
                `Somente a coluna ${configuracao.campo} será modificada.\n\n` +
                "PNs repetidos na planilha terão suas quantidades agrupadas.",

            textoConfirmar: "Sim, atualizar",

            textoCancelar: "Cancelar",

            corConfirmar: "#0d9488",

            icone: "question"

        });

        if (!confirmar) {
            return;
        }

        mostrarLoading(
            `Atualizando ${configuracao.nome}...`
        );

        mensagemFinal.hidden = true;

        InventarioAlertas.loading(
            "Atualizando inventário...",
            "Aguarde enquanto as quantidades são gravadas no banco de dados."
        );

        try {

            // ------------------------------------------
            // ENVIO DO TOKEN PARA ATUALIZAÇÃO
            // ------------------------------------------

            const response = await fetch(
                `${API_URL}/executar-atualizacao`,
                {
                    method: "POST",

                    headers: {
                        "Content-Type": "application/json"
                    },

                    // O backend recupera o tipo e o campo
                    // exclusivamente pelo token.

                    body: JSON.stringify({
                        confirmar: true,
                        token: tokenConfirmacao
                    })
                }
            );

            if (!response.ok) {

                throw new Error(
                    await obterErro(response)
                );
            }

            const dados = await response.json();

            // ------------------------------------------
            // FINALIZAÇÃO
            // ------------------------------------------

            tokenImportacao = null;

            areaConfirmar.hidden = true;

            btnAtualizar.disabled = true;

            statusAnalise.textContent = "Atualização concluída";

            statusAnalise.className =
                "status-badge sucesso";

            const mensagemSucesso =
                `${dados.mensagem || `${configuracao.nome} atualizado com sucesso!`}\n\n` +

                `PNs processados: ${
                    formatarNumero(dados.registros_processados)
                }\n` +

                `Registros encontrados: ${
                    formatarNumero(dados.registros_encontrados)
                }\n` +

                `Registros atualizados: ${
                    formatarNumero(dados.registros_atualizados)
                }\n` +

                `Registros sem alteração: ${
                    formatarNumero(dados.registros_sem_alteracao)
                }\n` +

                `PNs não encontrados: ${
                    formatarNumero(dados.pns_nao_encontrados)
                }`;

            mostrarMensagem(
                mensagemFinal,
                mensagemSucesso,
                "sucesso"
            );

            InventarioAlertas.fechar();

            await InventarioAlertas.sucesso(
                `${configuracao.nome} atualizado!`,
                mensagemSucesso
            );

        } catch (erro) {

            console.error(
                "[ATUALIZAÇÃO INVENTÁRIO] Erro na atualização:",
                erro
            );

            mostrarMensagem(
                mensagemFinal,
                erro.message,
                "erro"
            );

            InventarioAlertas.fechar();

            await InventarioAlertas.erro(
                "Erro ao atualizar inventário",
                erro.message
            );

        } finally {

            ocultarLoading();
        }
    });

    // ==================================================
    // INICIALIZAÇÃO
    // ==================================================

    limparResultado();

    btnAnalisar.disabled = true;

    btnAtualizar.disabled = true;

});