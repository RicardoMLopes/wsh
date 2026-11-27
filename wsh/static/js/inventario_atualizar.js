// ======================================================
// INVENTÁRIO - ATUALIZAÇÃO DAS CONTAGENS
// ======================================================

document.addEventListener("DOMContentLoaded", () => {

    // ==================================================
    // ELEMENTOS
    // ==================================================

    const arquivoInput = document.getElementById("arquivoAtualizacao");
    const nomeArquivo = document.getElementById("nomeArquivoAtualizacao");
    const btnAnalisar = document.getElementById("btnAnalisarAtualizacao");
    const btnAtualizar = document.getElementById("btnAtualizarInventario");

    const resultado = document.getElementById("resultadoAtualizacao");
    const statusAnalise = document.getElementById("statusAnaliseAtualizacao");

    const totalRegistros = document.getElementById("totalRegistrosAtualizacao");
    const totalValidos = document.getElementById("totalValidosAtualizacao");
    const totalErros = document.getElementById("totalErrosAtualizacao");

    const mensagemAnalise = document.getElementById("mensagemAnaliseAtualizacao");
    const areaConfirmar = document.getElementById("areaConfirmarAtualizacao");

    const loading = document.getElementById("loadingAtualizacao");
    const textoLoading = document.getElementById("textoLoadingAtualizacao");

    const mensagemFinal = document.getElementById("mensagemFinalAtualizacao");

    // ==================================================
    // CONFIGURAÇÕES
    // ==================================================

    const API_URL = "/inventario";

    let tokenImportacao = null;
    let arquivoSelecionado = null;

    // ==================================================
    // UTILITÁRIOS
    // ==================================================

    function mostrarLoading(mensagem) {

        loading.hidden = false;
        textoLoading.textContent = mensagem;

        btnAnalisar.disabled = true;
        btnAtualizar.disabled = true;

    }

    function ocultarLoading() {

        loading.hidden = true;

        btnAnalisar.disabled = !arquivoSelecionado;

    }

    function mostrarMensagem(elemento, mensagem, tipo = "") {

        elemento.textContent = mensagem;

        elemento.className = tipo
            ? `mensagem ${tipo}`
            : "mensagem";

        elemento.hidden = false;

    }

    function limparResultado() {

        tokenImportacao = null;

        resultado.hidden = true;
        areaConfirmar.hidden = true;
        mensagemAnalise.hidden = true;
        mensagemFinal.hidden = true;

        statusAnalise.textContent = "Aguardando análise";
        statusAnalise.className = "status-badge";

        totalRegistros.textContent = "0";
        totalValidos.textContent = "0";
        totalErros.textContent = "0";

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

            return "Não foi possível concluir a operação.";

        } catch {

            return "Erro de comunicação com o servidor.";

        }

    }

    // ==================================================
    // SELEÇÃO DO ARQUIVO
    // ==================================================

    arquivoInput.addEventListener("change", () => {

        arquivoSelecionado = arquivoInput.files[0] || null;

        limparResultado();

        mensagemFinal.hidden = true;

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

        btnAnalisar.disabled = false;

        InventarioAlertas.toast(
            "Planilha selecionada com sucesso!"
        );

    });

    // ==================================================
    // ANALISAR PLANILHA
    // ==================================================

    btnAnalisar.addEventListener("click", async () => {

        if (!arquivoSelecionado) {
            return;
        }

        limparResultado();

        mensagemFinal.hidden = true;

        mostrarLoading("Analisando planilha de atualização...");

        InventarioAlertas.loading(
            "Analisando planilha...",
            "Estamos verificando os registros e as contagens."
        );

        try {

            const formData = new FormData();

            formData.append("arquivo", arquivoSelecionado);

            const response = await fetch(
                `${API_URL}/analisar-atualizacao`,
                {
                    method: "POST",
                    body: formData
                }
            );

            if (!response.ok) {
                throw new Error(await obterErro(response));
            }

            const dados = await response.json();

            // ------------------------------------------
            // RESUMO
            // ------------------------------------------

            const resumo = dados.resumo || {};

            const quantidadeTotal = resumo.total_registros || 0;
            const quantidadeValidos = resumo.registros_validos || 0;
            const quantidadeErros = resumo.total_erros || 0;

            totalRegistros.textContent =
                quantidadeTotal.toLocaleString("pt-BR");

            totalValidos.textContent =
                quantidadeValidos.toLocaleString("pt-BR");

            totalErros.textContent =
                quantidadeErros.toLocaleString("pt-BR");

            resultado.hidden = false;

            // ------------------------------------------
            // VALIDAÇÃO
            // ------------------------------------------

            if (
                dados.status === "aprovado" &&
                quantidadeErros === 0 &&
                dados.token
            ) {

                tokenImportacao = dados.token;

                statusAnalise.textContent = "Aprovada";
                statusAnalise.className = "status-badge sucesso";

                mostrarMensagem(
                    mensagemAnalise,
                    "Planilha aprovada! Os registros estão prontos para atualização.",
                    "sucesso"
                );

                areaConfirmar.hidden = false;

                btnAtualizar.disabled = false;

                InventarioAlertas.fechar();

                InventarioAlertas.sucesso(
                    "Análise concluída!",
                    `${quantidadeValidos.toLocaleString("pt-BR")} registros foram validados e estão prontos para atualização.`
                );

            } else {

                tokenImportacao = null;

                statusAnalise.textContent = "Com inconsistências";
                statusAnalise.className = "status-badge erro";

                mostrarMensagem(
                    mensagemAnalise,
                    `A planilha possui ${quantidadeErros} erros. Corrija as inconsistências e envie novamente.`,
                    "erro"
                );

                areaConfirmar.hidden = true;

                InventarioAlertas.fechar();

                InventarioAlertas.erro(
                    "Planilha com inconsistências",
                    `Foram encontrados ${quantidadeErros} erros. Corrija a planilha antes de atualizar o inventário.`
                );

            }

        } catch (erro) {

            console.error(
                "[INVENTARIO ATUALIZAR] Erro na análise:",
                erro
            );

            InventarioAlertas.fechar();

            mostrarMensagem(
                mensagemFinal,
                erro.message,
                "erro"
            );

            InventarioAlertas.erro(
                "Erro ao analisar planilha",
                erro.message
            );

        } finally {

            ocultarLoading();

        }

    });

    // ==================================================
    // ATUALIZAR INVENTÁRIO
    // ==================================================

    btnAtualizar.addEventListener("click", async () => {

        if (!tokenImportacao) {

            InventarioAlertas.aviso(
                "Análise necessária",
                "Realize a análise da planilha antes de atualizar."
            );

            return;

        }

        const confirmar = await InventarioAlertas.confirmar({

            titulo: "Atualizar inventário?",

            mensagem:
                "Deseja realmente atualizar as contagens do inventário?\n\n" +
                "Somente Contagem 1, Contagem 2 e Contagem 3 serão atualizadas.",

            textoConfirmar: "Sim, atualizar",

            textoCancelar: "Cancelar",

            corConfirmar: "#0d9488",

            icone: "question"

        });

        if (!confirmar) {
            return;
        }

        mostrarLoading("Atualizando inventário no banco de dados...");

        mensagemFinal.hidden = true;

        InventarioAlertas.loading(
            "Atualizando inventário...",
            "Aguarde enquanto os registros são processados no banco de dados."
        );

        try {

            const response = await fetch(
                `${API_URL}/atualizar`,
                {
                    method: "POST",

                    headers: {
                        "Content-Type": "application/json"
                    },

                    body: JSON.stringify({
                        confirmar: true,
                        token: tokenImportacao
                    })

                }
            );

            if (!response.ok) {
                throw new Error(await obterErro(response));
            }

            const dados = await response.json();

            // ------------------------------------------
            // FINALIZAÇÃO
            // ------------------------------------------

            tokenImportacao = null;

            btnAtualizar.disabled = true;

            const mensagemSucesso =
                `${dados.mensagem}\n\n` +
                `Registros processados: ${
                    Number(dados.registros_processados || 0).toLocaleString("pt-BR")
                }\n` +
                `Registros afetados: ${
                    Number(dados.registros_afetados || 0).toLocaleString("pt-BR")
                }\n` +
                `Registros sem contagem: ${
                    Number(dados.registros_sem_contagem || 0).toLocaleString("pt-BR")
                }`;

            mostrarMensagem(
                mensagemFinal,
                mensagemSucesso,
                "sucesso"
            );

            areaConfirmar.hidden = true;

            statusAnalise.textContent = "Atualização concluída";
            statusAnalise.className = "status-badge sucesso";

            InventarioAlertas.fechar();

            await InventarioAlertas.sucesso(
                "Inventário atualizado!",
                mensagemSucesso
            );

        } catch (erro) {

            console.error(
                "[INVENTARIO ATUALIZAR] Erro:",
                erro
            );

            mostrarMensagem(
                mensagemFinal,
                erro.message,
                "erro"
            );

            InventarioAlertas.fechar();

            InventarioAlertas.erro(
                "Erro ao atualizar inventário",
                erro.message
            );

        } finally {

            loading.hidden = true;

            btnAnalisar.disabled = !arquivoSelecionado;

        }

    });

});