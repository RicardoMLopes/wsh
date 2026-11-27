(() => {
    "use strict";

    // =========================================================
    // CONFIGURAÇÕES
    // =========================================================

    const API_URL = "/inventario/resultados/dados";

    const elementos = {
        filtroPN: document.getElementById("filtroPN"),
        filtroPosition: document.getElementById("filtroPosition"),
        dataInicio: document.getElementById("dataInicio"),
        dataFim: document.getElementById("dataFim"),

        btnPesquisar: document.getElementById("btnPesquisar"),
        btnLimpar: document.getElementById("btnLimpar"),
        btnExportar: document.getElementById("btnExportar"),

        limiteRegistros: document.getElementById("limiteRegistros"),

        totalCadastrados: document.getElementById("totalCadastrados"),
        totalEncontrados: document.getElementById("totalEncontrados"),
        paginaAtualIndicador: document.getElementById("paginaAtualIndicador"),

        textoResultados: document.getElementById("textoResultados"),

        loading: document.getElementById("loadingResultados"),
        containerTabela: document.getElementById("containerTabela"),
        listaResultados: document.getElementById("listaResultados"),
        semResultados: document.getElementById("semResultados"),

        paginacaoContainer: document.getElementById("paginacaoContainer"),
        informacaoPaginacao: document.getElementById("informacaoPaginacao"),
        paginaAtual: document.getElementById("paginaAtual"),

        btnPrimeira: document.getElementById("btnPrimeira"),
        btnAnterior: document.getElementById("btnAnterior"),
        btnProxima: document.getElementById("btnProxima"),
        btnUltima: document.getElementById("btnUltima")
    };

    // =========================================================
    // VERIFICAÇÃO DOS ELEMENTOS
    // =========================================================

    const elementosObrigatorios = [
        "filtroPN",
        "filtroPosition",
        "dataInicio",
        "dataFim",
        "btnPesquisar",
        "btnLimpar",
        "btnExportar",
        "limiteRegistros",
        "loading",
        "containerTabela",
        "listaResultados",
        "semResultados",
        "paginacaoContainer"
    ];

    const elementosAusentes = elementosObrigatorios.filter(
        nome => !elementos[nome]
    );

    if (elementosAusentes.length > 0) {
        console.error(
            "[Inventário] Elementos HTML não encontrados:",
            elementosAusentes
        );

        return;
    }

    // =========================================================
    // ESTADO DA TELA
    // =========================================================

    let estado = {
        pagina: 1,
        limite: Number(elementos.limiteRegistros.value) || 10,
        totalPaginas: 0,
        totalRegistros: 0
    };

    // =========================================================
    // FORMATAÇÃO
    // =========================================================

    function formatarNumero(valor) {
        return Number(valor || 0).toLocaleString("pt-BR");
    }

    function formatarData(valor) {
        if (!valor || valor === "--") {
            return "--";
        }

        const data = new Date(valor);

        if (Number.isNaN(data.getTime())) {
            return "--";
        }

        return data.toLocaleString("pt-BR", {
            timeZone: "America/Sao_Paulo",
            day: "2-digit",
            month: "2-digit",
            year: "numeric",
            hour: "2-digit",
            minute: "2-digit"
        });
    }

    function formatarValor(valor) {
        if (
            valor === null ||
            valor === undefined ||
            valor === ""
        ) {
            return "--";
        }

        return String(valor);
    }

    // =========================================================
    // CONTROLE DE EXIBIÇÃO
    // =========================================================

    function mostrarLoading(ativo) {
        elementos.loading.hidden = !ativo;

        if (ativo) {
            elementos.containerTabela.hidden = true;
            elementos.semResultados.hidden = true;
            elementos.paginacaoContainer.hidden = true;
        }
    }

    function mostrarSemResultados(titulo, mensagem) {
        const tituloElemento =
            elementos.semResultados.querySelector("h3");

        const mensagemElemento =
            elementos.semResultados.querySelector("p");

        if (tituloElemento) {
            tituloElemento.textContent = titulo;
        }

        if (mensagemElemento) {
            mensagemElemento.textContent = mensagem;
        }

        elementos.semResultados.hidden = false;
        elementos.containerTabela.hidden = true;
        elementos.paginacaoContainer.hidden = true;
    }

    // =========================================================
    // CRIAÇÃO DAS CÉLULAS
    // =========================================================

    function criarCelula(valor, classe = "") {
        const td = document.createElement("td");

        if (classe) {
            td.className = classe;
        }

        td.textContent = formatarValor(valor);

        return td;
    }

    function criarCelulaData(valor) {
        return criarCelula(
            formatarData(valor),
            "coluna-data"
        );
    }

    function criarCelulaNumerica(valor) {
        return criarCelula(
            valor,
            "coluna-numerica"
        );
    }

    function criarCelulaBooleano(valor) {
        return criarCelula(
            valor,
            "coluna-booleano"
        );
    }

    // =========================================================
    // RENDERIZAÇÃO DA TABELA
    // =========================================================

    function renderizarTabela(registros) {
        elementos.listaResultados.replaceChildren();

        registros.forEach(registro => {
            const tr = document.createElement("tr");

            // 1 - ID
            tr.appendChild(
                criarCelula(registro.id, "coluna-id")
            );

            // 2 - PN
            tr.appendChild(
                criarCelula(registro.pn, "coluna-pn")
            );

            // 3 - Position
            tr.appendChild(
                criarCelula(registro.position, "coluna-position")
            );

            // 4 - Position Aux
            tr.appendChild(
                criarCelula(registro.position_aux, "coluna-position-aux")
            );

            // 5 - Description
            const descricao = criarCelula(
                registro.description,
                "coluna-description"
            );

            descricao.title = registro.description || "";
            tr.appendChild(descricao);

            // 6 - Valor Unitário
            tr.appendChild(
                criarCelulaNumerica(registro.valor_unitario)
            );

            // 7 - Valor Total Antes Inventário
            tr.appendChild(
                criarCelulaNumerica(registro.valor_total_antes_inventario)
            );

            // 8 - Saldo Anterior
            tr.appendChild(
                criarCelulaNumerica(registro.saldo_anterior)
            );

            // 9 - Frozen
            tr.appendChild(
                criarCelulaNumerica(registro.frozen)
            );

            // 10 - Contagem 1
            tr.appendChild(
                criarCelulaNumerica(registro.contagem_1)
            );

            // 11 - Delta 1
            tr.appendChild(
                criarCelulaNumerica(registro.delta_1)
            );

            // 12 - Just Fiscal sem GRN 1
            tr.appendChild(
                criarCelulaNumerica(registro.just_fiscal_sem_grn1)
            );

            // 13 - Just Retira
            tr.appendChild(
                criarCelulaNumerica(registro.just_retira)
            );

            // 14 - Just Emergencial
            tr.appendChild(
                criarCelulaNumerica(registro.just_emergencial)
            );

            // 15 - Sobrante Reclamação Cliente
            tr.appendChild(
                criarCelulaNumerica(registro.sobrante_reclamacao_cliente)
            );

            // 16 - Delta 2
            tr.appendChild(
                criarCelulaNumerica(registro.delta_2)
            );

            // 17 - Divergência Valor Unitário
            tr.appendChild(
                criarCelulaNumerica(registro.divergencia_valor_unitario)
            );

            // 18 - Contagem 2
            tr.appendChild(
                criarCelulaNumerica(registro.contagem_2)
            );

            // 19 - Comparativo 1 x 2
            tr.appendChild(
                criarCelulaBooleano(registro.comparativo_contagem_1_2)
            );

            // 20 - Contagem 3
            tr.appendChild(
                criarCelulaNumerica(registro.contagem_3)
            );

            // 21 - Comparativo 1 x 2 x 3
            tr.appendChild(
                criarCelulaBooleano(registro.comparativo_contagem_1_2_3)
            );

            // 22 - Delta Final
            tr.appendChild(
                criarCelulaNumerica(registro.delta_final)
            );

            // 23 - Valor Ajuste
            tr.appendChild(
                criarCelulaNumerica(registro.valor_ajuste)
            );

            // 24 - Item Group
            tr.appendChild(
                criarCelula(registro.item_group)
            );

            // 25 - Negócio
            tr.appendChild(
                criarCelula(registro.negocio)
            );

            // 26 - Data de Criação
            tr.appendChild(
                criarCelulaData(registro.criado_em)
            );

            // 27 - Última Atualização
            tr.appendChild(
                criarCelulaData(registro.data_atualizacao)
            );

            elementos.listaResultados.appendChild(tr);
        });
    }

    // =========================================================
    // INDICADORES
    // =========================================================

    function atualizarIndicadores(dados) {
        if (elementos.totalCadastrados) {
            elementos.totalCadastrados.textContent =
                formatarNumero(dados.total_cadastrados);
        }

        if (elementos.totalEncontrados) {
            elementos.totalEncontrados.textContent =
                formatarNumero(dados.total_registros);
        }

        if (elementos.paginaAtualIndicador) {
            elementos.paginaAtualIndicador.textContent =
                `${dados.pagina} / ${dados.total_paginas}`;
        }
    }

    // =========================================================
    // PAGINAÇÃO
    // =========================================================

    function atualizarPaginacao(dados) {
        const pagina = dados.pagina;
        const totalPaginas = dados.total_paginas;

        estado.pagina = pagina;
        estado.totalPaginas = totalPaginas;
        estado.totalRegistros = dados.total_registros;

        if (elementos.paginaAtual) {
            elementos.paginaAtual.textContent = pagina;
        }

        if (elementos.informacaoPaginacao) {
            elementos.informacaoPaginacao.textContent =
                `Página ${pagina} de ${totalPaginas}`;
        }

        if (elementos.textoResultados) {
            elementos.textoResultados.textContent =
                `${formatarNumero(dados.total_registros)} registro(s) encontrado(s)`;
        }

        if (elementos.btnPrimeira) {
            elementos.btnPrimeira.disabled = pagina <= 1;
        }

        if (elementos.btnAnterior) {
            elementos.btnAnterior.disabled = pagina <= 1;
        }

        if (elementos.btnProxima) {
            elementos.btnProxima.disabled =
                pagina >= totalPaginas;
        }

        if (elementos.btnUltima) {
            elementos.btnUltima.disabled =
                pagina >= totalPaginas;
        }

        elementos.paginacaoContainer.hidden =
            totalPaginas <= 1;
    }

    // =========================================================
    // PARÂMETROS DOS FILTROS
    // =========================================================

    function montarParametros() {
        const parametros = new URLSearchParams();

        parametros.set("pagina", estado.pagina);
        parametros.set("limite", estado.limite);

        const pn = elementos.filtroPN.value.trim();
        const position = elementos.filtroPosition.value.trim();

        const dataInicio = elementos.dataInicio.value;
        const dataFim = elementos.dataFim.value;

        if (pn) {
            parametros.set("pn", pn);
        }

        if (position) {
            parametros.set("position", position);
        }

        if (dataInicio) {
            parametros.set("data_inicio", dataInicio);
        }

        if (dataFim) {
            parametros.set("data_fim", dataFim);
        }

        return parametros;
    }

    // =========================================================
    // ATUALIZAR FILTROS COM RESPOSTA DO BACKEND
    // =========================================================

    function atualizarFiltrosAplicados(dados) {
        if (!dados.filtros_aplicados) {
            return;
        }

        const filtros = dados.filtros_aplicados;

        elementos.dataInicio.value =
            filtros.data_inicio || "";

        elementos.dataFim.value =
            filtros.data_fim || "";
    }

    // =========================================================
    // CARREGAMENTO DOS REGISTROS
    // =========================================================

    async function carregarResultados() {
        mostrarLoading(true);

        try {
            const parametros = montarParametros();

            const resposta = await fetch(
                `${API_URL}?${parametros.toString()}`,
                {
                    method: "GET",
                    headers: {
                        "Accept": "application/json"
                    }
                }
            );

            if (!resposta.ok) {
                throw new Error(
                    `Erro HTTP: ${resposta.status}`
                );
            }

            const dados = await resposta.json();

            if (dados.status !== "sucesso") {
                throw new Error(
                    dados.mensagem ||
                    "Não foi possível consultar o inventário."
                );
            }

            // Atualiza as datas conforme o backend
            atualizarFiltrosAplicados(dados);

            // Atualiza indicadores
            atualizarIndicadores(dados);

            // Atualiza paginação
            atualizarPaginacao(dados);

            if (
                dados.registros &&
                dados.registros.length > 0
            ) {
                renderizarTabela(dados.registros);

                elementos.containerTabela.hidden = false;
                elementos.semResultados.hidden = true;

            } else {
                elementos.listaResultados.replaceChildren();

                mostrarSemResultados(
                    "Nenhum registro encontrado",
                    "Não encontramos registros com os filtros informados."
                );
            }

        } catch (erro) {
            console.error(
                "[Inventário] Erro ao carregar:",
                erro
            );

            elementos.listaResultados.replaceChildren();

            mostrarSemResultados(
                "Erro ao consultar inventário",
                "Não foi possível carregar os registros. Verifique sua conexão e tente novamente."
            );

            if (elementos.textoResultados) {
                elementos.textoResultados.textContent =
                    "Falha na consulta";
            }

        } finally {
            mostrarLoading(false);
        }
    }

    // =========================================================
    // AÇÕES DOS FILTROS
    // =========================================================

    function pesquisar() {
        estado.pagina = 1;
        carregarResultados();
    }

    function limparFiltros() {
        elementos.filtroPN.value = "";
        elementos.filtroPosition.value = "";

        // Limpa as datas para que o backend
        // aplique novamente o mês atual.
        elementos.dataInicio.value = "";
        elementos.dataFim.value = "";

        estado.pagina = 1;

        carregarResultados();
    }

    // =========================================================
    // VALIDAÇÃO DAS DATAS
    // =========================================================

    function validarDatas() {
        const inicio = elementos.dataInicio.value;
        const fim = elementos.dataFim.value;

        if (inicio && fim && inicio > fim) {
            alert(
                "A data inicial não pode ser maior que a data final."
            );

            return false;
        }

        return true;
    }

    // =========================================================
    // EXPORTAÇÃO PARA EXCEL
    // =========================================================

    function exportarExcel() {
        const parametros = new URLSearchParams();

        const pn = elementos.filtroPN.value.trim();
        const position = elementos.filtroPosition.value.trim();

        const dataInicio = elementos.dataInicio.value;
        const dataFim = elementos.dataFim.value;

        if (pn) {
            parametros.set("pn", pn);
        }

        if (position) {
            parametros.set("position", position);
        }

        if (dataInicio) {
            parametros.set("data_inicio", dataInicio);
        }

        if (dataFim) {
            parametros.set("data_fim", dataFim);
        }

        const url =
            `${API_URL.replace("/resultados/dados", "/excel/exportar")}?${parametros.toString()}`;

        window.location.href = url;
    }

    // =========================================================
    // EVENTOS DOS FILTROS
    // =========================================================

    elementos.btnPesquisar.addEventListener("click", () => {
        if (validarDatas()) {
            pesquisar();
        }
    });

    elementos.btnLimpar.addEventListener(
        "click",
        limparFiltros
    );

    elementos.limiteRegistros.addEventListener(
        "change",
        () => {
            estado.limite =
                Number(elementos.limiteRegistros.value) || 10;

            estado.pagina = 1;

            carregarResultados();
        }
    );

    // =========================================================
    // EVENTOS DA PAGINAÇÃO
    // =========================================================

    if (elementos.btnPrimeira) {
        elementos.btnPrimeira.addEventListener("click", () => {
            estado.pagina = 1;
            carregarResultados();
        });
    }

    if (elementos.btnAnterior) {
        elementos.btnAnterior.addEventListener("click", () => {
            if (estado.pagina > 1) {
                estado.pagina--;
                carregarResultados();
            }
        });
    }

    if (elementos.btnProxima) {
        elementos.btnProxima.addEventListener("click", () => {
            if (estado.pagina < estado.totalPaginas) {
                estado.pagina++;
                carregarResultados();
            }
        });
    }

    if (elementos.btnUltima) {
        elementos.btnUltima.addEventListener("click", () => {
            estado.pagina = estado.totalPaginas;
            carregarResultados();
        });
    }

    // =========================================================
    // PESQUISA PRESSIONANDO ENTER
    // =========================================================

    [
        elementos.filtroPN,
        elementos.filtroPosition
    ].forEach(campo => {
        campo.addEventListener("keydown", evento => {
            if (
                evento.key === "Enter" &&
                validarDatas()
            ) {
                pesquisar();
            }
        });
    });

    // =========================================================
    // EVENTO DE EXPORTAÇÃO
    // =========================================================

    elementos.btnExportar.addEventListener("click", () => {
        if (!validarDatas()) {
            return;
        }

        exportarExcel();
    });

    // =========================================================
    // CONSULTA INICIAL
    // =========================================================

    carregarResultados();

})();