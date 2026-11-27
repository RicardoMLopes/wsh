document.addEventListener("DOMContentLoaded", () => {

    const API_URL = "/dashboard/dados";

    let graficoStatus = null;
    let graficoAtualizacoes = null;

    const elementos = {
        totalRegistros: document.getElementById("totalRegistros"),
        totalAtualizados: document.getElementById("totalAtualizados"),
        totalNaoAtualizados: document.getElementById("totalNaoAtualizados"),
        ultimaAtualizacao: document.getElementById("ultimaAtualizacao"),

        legendaAtualizados: document.getElementById("legendaAtualizados"),
        legendaNaoAtualizados: document.getElementById("legendaNaoAtualizados"),

        graficoStatus: document.getElementById("graficoStatusInventario"),
        graficoAtualizacoes: document.getElementById("graficoAtualizacoes"),

        periodoAtualizacoes: document.getElementById("periodoAtualizacoes"),

        listaUltimasAtualizacoes: document.getElementById("listaUltimasAtualizacoes"),
        semUltimasAtualizacoes: document.getElementById("semUltimasAtualizacoes"),

        btnAtualizar: document.getElementById("btnAtualizarDashboard"),
        loading: document.getElementById("dashboardLoading")
    };


    // =====================================================
    // FORMATAÇÃO
    // =====================================================

    function formatarNumero(valor) {
        return Number(valor || 0).toLocaleString("pt-BR");
    }


    function formatarData(valor) {

        if (!valor) {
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


    function criarCelula(valor) {

        const td = document.createElement("td");

        td.textContent = valor ?? "";

        return td;
    }


    // =====================================================
    // LOADING
    // =====================================================

    function controlarLoading(ativo) {

        if (elementos.loading) {
            elementos.loading.style.display = ativo ? "flex" : "none";
        }

        if (elementos.btnAtualizar) {

            elementos.btnAtualizar.disabled = ativo;

            elementos.btnAtualizar.innerHTML = ativo
                ? "<span>↻</span> Atualizando..."
                : "<span>↻</span> Atualizar painel";
        }
    }


    // =====================================================
    // INDICADORES
    // =====================================================

    function atualizarIndicadores(dados) {

        const total = Number(dados.total_registros || 0);
        const atualizados = Number(dados.total_atualizados || 0);
        const naoAtualizados = Number(dados.total_nao_atualizados || 0);

        elementos.totalRegistros.textContent = formatarNumero(total);

        elementos.totalAtualizados.textContent = formatarNumero(atualizados);

        elementos.totalNaoAtualizados.textContent = formatarNumero(naoAtualizados);

        elementos.ultimaAtualizacao.textContent =
            formatarData(dados.ultima_atualizacao);

        elementos.legendaAtualizados.textContent =
            formatarNumero(atualizados);

        elementos.legendaNaoAtualizados.textContent =
            formatarNumero(naoAtualizados);
    }


    // =====================================================
    // GRÁFICO DE STATUS
    // =====================================================

    function montarGraficoStatus(dados) {

        if (!elementos.graficoStatus || typeof Chart === "undefined") {
            return;
        }

        const atualizados = Number(dados.total_atualizados || 0);
        const naoAtualizados = Number(dados.total_nao_atualizados || 0);

        if (graficoStatus) {
            graficoStatus.destroy();
        }

        graficoStatus = new Chart(elementos.graficoStatus, {

            type: "doughnut",

            data: {
                labels: [
                    "Atualizados",
                    "Não atualizados"
                ],

                datasets: [{
                    data: [
                        atualizados,
                        naoAtualizados
                    ],

                    backgroundColor: [
                        "#16a34a",
                        "#f59e0b"
                    ],

                    borderWidth: 0,
                    hoverOffset: 6
                }]
            },

            options: {

                responsive: true,
                maintainAspectRatio: false,

                cutout: "72%",

                plugins: {

                    legend: {
                        display: false
                    },

                    tooltip: {
                        callbacks: {
                            label: function (context) {

                                const valor = context.raw || 0;

                                return `${context.label}: ${formatarNumero(valor)}`;
                            }
                        }
                    }
                }
            }
        });
    }


    // =====================================================
    // GRÁFICO DE ATUALIZAÇÕES POR PERÍODO
    // =====================================================

    function montarGraficoAtualizacoes(dados) {

        if (!elementos.graficoAtualizacoes || typeof Chart === "undefined") {
            return;
        }

        const labels = dados.labels || [];
        const valores = dados.valores || [];

        if (graficoAtualizacoes) {
            graficoAtualizacoes.destroy();
        }

        graficoAtualizacoes = new Chart(elementos.graficoAtualizacoes, {

            type: "bar",

            data: {

                labels: labels,

                datasets: [{
                    label: "Registros atualizados",

                    data: valores,

                    backgroundColor: "#2563eb",

                    borderRadius: 6,

                    maxBarThickness: 35
                }]
            },

            options: {

                responsive: true,
                maintainAspectRatio: false,

                plugins: {

                    legend: {
                        display: false
                    },

                    tooltip: {
                        callbacks: {
                            label: function (context) {
                                return `${formatarNumero(context.raw)} registros`;
                            }
                        }
                    }
                },

                scales: {

                    x: {
                        grid: {
                            display: false
                        }
                    },

                    y: {
                        beginAtZero: true,

                        ticks: {
                            precision: 0
                        }
                    }
                }
            }
        });
    }


    // =====================================================
    // ÚLTIMAS ATUALIZAÇÕES
    // =====================================================

    function montarTabelaUltimasAtualizacoes(registros) {

        const tbody = elementos.listaUltimasAtualizacoes;

        tbody.innerHTML = "";

        if (!registros || registros.length === 0) {

            tbody.closest(".tabela-dashboard-container").style.display = "none";

            elementos.semUltimasAtualizacoes.style.display = "block";

            return;
        }

        tbody.closest(".tabela-dashboard-container").style.display = "block";

        elementos.semUltimasAtualizacoes.style.display = "none";

        registros.forEach(registro => {

            const tr = document.createElement("tr");

            tr.appendChild(criarCelula(registro.pn));
            tr.appendChild(criarCelula(registro.position));
            tr.appendChild(criarCelula(registro.description));

            tr.appendChild(criarCelula(registro.contagem_1));
            tr.appendChild(criarCelula(registro.contagem_2));
            tr.appendChild(criarCelula(registro.contagem_3));

            tr.appendChild(
                criarCelula(formatarData(registro.data_atualizacao))
            );

            tbody.appendChild(tr);
        });
    }


    // =====================================================
    // CARREGAR DASHBOARD
    // =====================================================

    async function carregarDashboard() {

        controlarLoading(true);

        try {

            const periodo = elementos.periodoAtualizacoes?.value || 30;

            const params = new URLSearchParams({
                periodo: periodo
            });

            const response = await fetch(`${API_URL}?${params.toString()}`);

            if (!response.ok) {
                throw new Error(`Erro HTTP: ${response.status}`);
            }

            const dados = await response.json();

            if (dados.status !== "sucesso") {
                throw new Error(dados.mensagem || "Não foi possível carregar o dashboard.");
            }

            atualizarIndicadores(dados);

            montarGraficoStatus(dados);

            montarGraficoAtualizacoes(dados.atualizacoes_por_periodo || {});

            montarTabelaUltimasAtualizacoes(dados.ultimas_atualizacoes || []);

        } catch (erro) {

            console.error("[Dashboard] Erro ao carregar:", erro);

            if (window.Swal) {

                Swal.fire({
                    icon: "error",
                    title: "Erro ao carregar dashboard",
                    text: "Não foi possível consultar os dados do inventário."
                });

            } else {

                alert("Erro ao carregar os dados do dashboard.");
            }

        } finally {

            controlarLoading(false);
        }
    }


    // =====================================================
    // EVENTOS
    // =====================================================

    elementos.btnAtualizar?.addEventListener("click", () => {
        carregarDashboard();
    });


    elementos.periodoAtualizacoes?.addEventListener("change", () => {
        carregarDashboard();
    });


    // =====================================================
    // INICIALIZAÇÃO
    // =====================================================

    carregarDashboard();

});