// ======================================================
// INVENTÁRIO - IMPORTAÇÃO INICIAL
// ======================================================

const arquivo = document.getElementById("arquivo");
const nomeArquivo = document.getElementById("nomeArquivo");

const btnAnalisar = document.getElementById("btnAnalisar");
const btnImportar = document.getElementById("btnImportar");

const areaResultado = document.getElementById("areaResultado");
const areaImportacao = document.getElementById("areaImportacao");
const areaLoading = document.getElementById("areaLoading");

const textoLoading = document.getElementById("textoLoading");
const mensagemGeral = document.getElementById("mensagemGeral");
const mensagemAnalise = document.getElementById("mensagemAnalise");

const statusAnalise = document.getElementById("statusAnalise");

const totalRegistros = document.getElementById("totalRegistros");
const totalValidos = document.getElementById("totalValidos");
const totalErros = document.getElementById("totalErros");
const totalDuplicados = document.getElementById("totalDuplicados");

const areaErros = document.getElementById("areaErros");
const listaErros = document.getElementById("listaErros");

const areaDuplicados = document.getElementById("areaDuplicados");
const listaDuplicados = document.getElementById("listaDuplicados");

const areaPrevia = document.getElementById(
    "areaRegistrosIdentificadosPicking"
);
const listaPrevia = document.getElementById("listaPrevia");
const totalPrevia = document.getElementById("totalPrevia");

let tokenImportacao = null;


// ======================================================
// UTILITÁRIOS
// ======================================================

function mostrarLoading(mensagem) {

    areaLoading.hidden = false;
    textoLoading.textContent = mensagem;

}

function esconderLoading() {

    areaLoading.hidden = true;

}

function mostrarMensagem(mensagem, tipo = "sucesso") {

    mensagemGeral.textContent = mensagem;
    mensagemGeral.className = `mensagem-geral ${tipo}`;
    mensagemGeral.hidden = false;

}

function esconderMensagem() {

    mensagemGeral.hidden = true;

}

function formatarValor(valor) {

    if (valor === null || valor === undefined) {
        return "";
    }

    if (typeof valor === "object") {
        return JSON.stringify(valor);
    }

    return String(valor);

}

function adicionarCelula(linha, valor) {

    const td = document.createElement("td");

    td.textContent = formatarValor(valor);

    linha.appendChild(td);

}

function limparResultado() {

    console.log("[INVENTARIO] Executando limparResultado()");

    const elementos = {
        totalRegistros,
        totalValidos,
        totalErros,
        totalDuplicados,
        listaErros,
        listaDuplicados,
        listaPrevia,
        totalPrevia,
        mensagemAnalise,
        areaResultado,
        areaErros,
        areaDuplicados,
        areaPrevia,
        areaImportacao,
        btnImportar
    };

    Object.entries(elementos).forEach(([nome, elemento]) => {

        if (!elemento) {
            console.error(`[INVENTARIO] ELEMENTO AUSENTE: ${nome}`);
        }

    });

    totalRegistros.textContent = "0";
    totalValidos.textContent = "0";
    totalErros.textContent = "0";
    totalDuplicados.textContent = "0";

    listaErros.innerHTML = "";
    listaDuplicados.innerHTML = "";
    listaPrevia.innerHTML = "";

    totalPrevia.textContent = "0 registros";

    if (mensagemAnalise) mensagemAnalise.hidden = true;

    if (areaResultado) areaResultado.hidden = true;
    if (areaErros) areaErros.hidden = true;
    if (areaDuplicados) areaDuplicados.hidden = true;
    if (areaPrevia) areaPrevia.hidden = true;
    if (areaImportacao) areaImportacao.hidden = true;

    tokenImportacao = null;

    if (btnImportar) btnImportar.disabled = true;

}


// ======================================================
// TRATAMENTO DA RESPOSTA HTTP
// ======================================================

async function lerResposta(resposta) {

    const texto = await resposta.text();

    let dados;

    try {

        dados = texto ? JSON.parse(texto) : {};

    } catch (erro) {

        console.error(
            "[INVENTARIO] Resposta não é JSON:",
            texto
        );

        throw new Error(
            `O servidor retornou uma resposta inválida. HTTP ${resposta.status}. Consulte o terminal do servidor.`
        );

    }

    if (!resposta.ok) {

        const detalhe = dados.detail;

        let mensagem;

        if (typeof detalhe === "string") {

            mensagem = detalhe;

        } else if (detalhe) {

            mensagem = detalhe.mensagem || JSON.stringify(detalhe);

        } else {

            mensagem = dados.mensagem || `Erro HTTP ${resposta.status}`;

        }

        throw new Error(mensagem);

    }

    return dados;

}


// ======================================================
// EXIBIR PRÉVIA
// ======================================================

function exibirPreviaRegistros(registros) {

    if (!listaPrevia || !totalPrevia || !areaPrevia) {

        console.warn(
            "[INVENTARIO] Prévia indisponível: elementos não encontrados no HTML."
        );

        return;
    }

    listaPrevia.innerHTML = "";

    if (!registros || registros.length === 0) {

        areaPrevia.hidden = true;

        return;
    }

    registros.forEach(registro => {

        const tr = document.createElement("tr");

        adicionarCelula(tr, registro.pn);
        adicionarCelula(tr, registro.position);
        adicionarCelula(tr, registro.description);
        adicionarCelula(tr, registro.valor_unitario);

        listaPrevia.appendChild(tr);

    });

    totalPrevia.textContent = `${registros.length} registros`;

    areaPrevia.hidden = false;
}


// ======================================================
// EXIBIR INCONSISTÊNCIAS
// ======================================================

function exibirErros(erros) {

    listaErros.innerHTML = "";

    if (!erros || erros.length === 0) {

        areaErros.hidden = true;

        return;

    }

    areaErros.hidden = false;

    erros.forEach(item => {

        const detalhes = item.erros || [];

        detalhes.forEach(detalhe => {

            const tr = document.createElement("tr");

            adicionarCelula(tr, detalhe.linha || item.linha);
            adicionarCelula(tr, detalhe.pn || item.pn);
            adicionarCelula(tr, detalhe.position || item.position);
            adicionarCelula(tr, detalhe.campo);
            adicionarCelula(tr, detalhe.valor);
            adicionarCelula(tr, detalhe.erro || detalhe.mensagem);

            listaErros.appendChild(tr);

        });

    });

}


// ======================================================
// EXIBIR DUPLICIDADES
// ======================================================

function exibirDuplicados(duplicados) {

    listaDuplicados.innerHTML = "";

    if (!duplicados || duplicados.length === 0) {

        areaDuplicados.hidden = true;

        return;

    }

    areaDuplicados.hidden = false;

    duplicados.forEach(item => {

        const tr = document.createElement("tr");

        adicionarCelula(tr, item.pn);
        adicionarCelula(tr, item.position);
        adicionarCelula(tr, item.primeira_ocorrencia);
        adicionarCelula(tr, item.segunda_ocorrencia);
        adicionarCelula(tr, item.erro);

        listaDuplicados.appendChild(tr);

    });

}


// ======================================================
// SELEÇÃO DO ARQUIVO
// ======================================================

arquivo.addEventListener("change", function () {

    esconderMensagem();

    limparResultado();

    if (this.files.length > 0) {

        const arquivoSelecionado = this.files[0];

        const extensao = arquivoSelecionado.name
            .split(".")
            .pop()
            .toLowerCase();

        if (extensao !== "xlsx") {

            arquivo.value = "";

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

    } else {

        nomeArquivo.textContent = "Nenhum arquivo selecionado";

        btnAnalisar.disabled = true;

    }

});


// ======================================================
// ANALISAR PLANILHA
// ======================================================

btnAnalisar.addEventListener("click", async function () {

    if (!arquivo.files.length) {

        InventarioAlertas.aviso(
            "Selecione uma planilha",
            "Selecione uma planilha Excel antes de realizar a análise."
        );

        return;

    }

    const arquivoSelecionado = arquivo.files[0];

    const formData = new FormData();

    formData.append("arquivo", arquivoSelecionado);

    btnAnalisar.disabled = true;

    limparResultado();

    esconderMensagem();

    mostrarLoading("Analisando planilha Excel...");

    InventarioAlertas.loading(
        "Analisando planilha...",
        "Estamos verificando os registros e as inconsistências."
    );

    try {

        const resposta = await fetch(
            "/inventario/analisar-arquivo",
            {
                method: "POST",
                body: formData
            }
        );

        const dados = await lerResposta(resposta);

        console.log("[INVENTARIO] Resultado da análise:", dados);

        areaResultado.hidden = false;

        // ==============================================
        // RESUMO
        // ==============================================

        const resumo = dados.resumo || {};

        const erros = dados.erros || [];

        const duplicados = dados.duplicados_detalhes || [];

        const registros = dados.amostra_registros || [];

        const quantidadeRegistros =
            Number(resumo.total_registros || 0);

        const quantidadeValidos =
            Number(resumo.registros_validos ?? resumo.registros_importaveis ?? 0);

        const quantidadeErros =
            Number(resumo.total_erros || 0);

        const quantidadeDuplicados =
            Number(resumo.duplicados || 0);

        totalRegistros.textContent =
            quantidadeRegistros.toLocaleString("pt-BR");

        totalValidos.textContent =
            quantidadeValidos.toLocaleString("pt-BR");

        totalErros.textContent =
            quantidadeErros.toLocaleString("pt-BR");

        totalDuplicados.textContent =
            quantidadeDuplicados.toLocaleString("pt-BR");

        // ==============================================
        // PRÉVIA
        // ==============================================

        exibirPreviaRegistros(registros);

        // ==============================================
        // ERROS DETALHADOS
        // ==============================================

        exibirErros(erros);

        // ==============================================
        // DUPLICIDADES
        // ==============================================

        exibirDuplicados(duplicados);

        // ==============================================
        // SITUAÇÃO FINAL
        // ==============================================

        const possuiErros =
            quantidadeErros > 0 ||
            erros.length > 0;

        console.log(
            "[INVENTARIO] DIAGNÓSTICO DA APROVAÇÃO:",
            JSON.stringify({
                status: dados.status,
                tokenExiste: Boolean(dados.token),
                token: dados.token,
                quantidadeRegistros,
                quantidadeValidos,
                quantidadeErros,
                quantidadeDuplicados,
                errosLength: erros.length,
                possuiErros,
                statusCorreto: dados.status === "aprovado",
                condicaoSemErros: !possuiErros
            }, null, 2)
        );

        if (
            dados.status === "aprovado" &&
            !possuiErros &&
            dados.token
        ) {

            tokenImportacao = dados.token;

            statusAnalise.textContent = "Aprovada";

            statusAnalise.className = "status-badge sucesso";

            mensagemAnalise.textContent =
                `Planilha aprovada! ${quantidadeValidos.toLocaleString("pt-BR")} registros válidos e ${quantidadeDuplicados.toLocaleString("pt-BR")} duplicidades informativas. Todos os registros estão disponíveis para importação.`;

            mensagemAnalise.hidden = false;

            areaImportacao.hidden = false;

            btnImportar.disabled = false;

            InventarioAlertas.fechar();

            InventarioAlertas.sucesso(
                "Análise concluída!",
                `${quantidadeValidos.toLocaleString("pt-BR")} registros válidos foram encontrados. A planilha está pronta para importação.`
            );

        } else {

            tokenImportacao = null;

            statusAnalise.textContent = "Com inconsistências";

            statusAnalise.className = "status-badge erro";

            mensagemAnalise.textContent =
                `Foram encontrados ${quantidadeErros.toLocaleString("pt-BR")} erros. Corrija as inconsistências e realize uma nova análise.`;

            mensagemAnalise.hidden = false;

            areaImportacao.hidden = true;

            btnImportar.disabled = true;

            InventarioAlertas.fechar();

            InventarioAlertas.erro(
                "Planilha com inconsistências",
                `Foram encontrados ${quantidadeErros.toLocaleString("pt-BR")} erros. Consulte os detalhes na tela, corrija a planilha e envie novamente.`
            );

        }

    } catch (erro) {

        console.error(
            "[INVENTARIO] Erro na análise:",
            erro
        );

        InventarioAlertas.fechar();

        mostrarMensagem(
            erro.message || "Não foi possível analisar a planilha.",
            "erro"
        );

        InventarioAlertas.erro(
            "Erro ao analisar planilha",
            erro.message || "Não foi possível analisar a planilha."
        );

    } finally {

        esconderLoading();

        btnAnalisar.disabled = false;

    }

});


// ======================================================
// IMPORTAR PARA O BANCO DE DADOS
// ======================================================

btnImportar.addEventListener("click", async function () {

    if (!tokenImportacao) {

        InventarioAlertas.aviso(
            "Análise necessária",
            "Não existe uma análise válida para importar. Analise a planilha novamente."
        );

        return;

    }

    const confirmar = await InventarioAlertas.confirmar({

        titulo: "Confirmar importação?",

        mensagem:
            "Deseja realmente importar os dados para o banco de dados?\n\n" +
            "Essa operação irá inserir os registros do inventário.",

        textoConfirmar: "Sim, importar",

        textoCancelar: "Cancelar",

        corConfirmar: "#2563eb",

        icone: "question"

    });

    if (!confirmar) {
        return;
    }

    btnImportar.disabled = true;

    btnAnalisar.disabled = true;

    mostrarLoading("Importando registros para o banco de dados...");

    esconderMensagem();

    InventarioAlertas.loading(
        "Importando inventário...",
        "Aguarde enquanto os registros são gravados no banco de dados."
    );

    try {

        const resposta = await fetch(
            "/inventario/importar",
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

        const dados = await lerResposta(resposta);

        tokenImportacao = null;

        areaImportacao.hidden = true;

        statusAnalise.textContent = "Importação concluída";

        statusAnalise.className = "status-badge sucesso";

        const mensagemSucesso =
            dados.mensagem ||
            `Importação concluída com sucesso. ${Number(dados.total_importados ?? 0).toLocaleString("pt-BR")} registros importados.`;

        mostrarMensagem(
            mensagemSucesso,
            "sucesso"
        );

        InventarioAlertas.fechar();

        await InventarioAlertas.sucesso(
            "Importação concluída!",
            mensagemSucesso
        );

    } catch (erro) {

        console.error(
            "[INVENTARIO] Erro na importação:",
            erro
        );

        mostrarMensagem(
            erro.message || "Não foi possível importar os dados.",
            "erro"
        );

        InventarioAlertas.fechar();

        InventarioAlertas.erro(
            "Erro na importação",
            erro.message || "Não foi possível importar os dados."
        );

        btnImportar.disabled = false;

    } finally {

        esconderLoading();

        btnAnalisar.disabled = false;

    }

});