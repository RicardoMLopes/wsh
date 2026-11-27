const InventarioAlertas = {

    // ==========================================
    // NOTIFICAÇÃO DE SUCESSO
    // ==========================================

    sucesso(titulo, mensagem = "") {

        return Swal.fire({
            icon: "success",
            title: titulo,
            text: mensagem,
            confirmButtonText: "OK",
            confirmButtonColor: "#2563eb",
            customClass: {
                popup: "inventario-swal"
            }
        });

    },


    // ==========================================
    // NOTIFICAÇÃO DE ERRO
    // ==========================================

    erro(titulo, mensagem = "") {

        return Swal.fire({
            icon: "error",
            title: titulo,
            text: mensagem,
            confirmButtonText: "Entendi",
            confirmButtonColor: "#dc2626"
        });

    },


    // ==========================================
    // NOTIFICAÇÃO DE ATENÇÃO
    // ==========================================

    aviso(titulo, mensagem = "") {

        return Swal.fire({
            icon: "warning",
            title: titulo,
            text: mensagem,
            confirmButtonText: "Entendi",
            confirmButtonColor: "#d97706"
        });

    },


    // ==========================================
    // INFORMAÇÃO
    // ==========================================

    informacao(titulo, mensagem = "") {

        return Swal.fire({
            icon: "info",
            title: titulo,
            text: mensagem,
            confirmButtonText: "OK",
            confirmButtonColor: "#2563eb"
        });

    },


    // ==========================================
    // CONFIRMAÇÃO
    // ==========================================

    async confirmar({
        titulo = "Deseja continuar?",
        mensagem = "",
        textoConfirmar = "Confirmar",
        textoCancelar = "Cancelar",
        corConfirmar = "#2563eb",
        icone = "question"
    } = {}) {

        const resultado = await Swal.fire({

            icon: icone,

            title: titulo,

            text: mensagem,

            showCancelButton: true,

            confirmButtonText: textoConfirmar,

            cancelButtonText: textoCancelar,

            confirmButtonColor: corConfirmar,

            cancelButtonColor: "#64748b",

            reverseButtons: true,

            focusCancel: true

        });

        return resultado.isConfirmed;

    },


    // ==========================================
    // LOADING
    // ==========================================

    loading(titulo = "Processando...", mensagem = "Aguarde um momento.") {

        Swal.fire({

            title: titulo,

            text: mensagem,

            allowOutsideClick: false,

            allowEscapeKey: false,

            showConfirmButton: false,

            didOpen: () => {

                Swal.showLoading();

            }

        });

    },


    // ==========================================
    // FECHAR LOADING
    // ==========================================

    fechar() {

        Swal.close();

    },


    // ==========================================
    // NOTIFICAÇÃO TOAST
    // ==========================================

    toast(mensagem, tipo = "success") {

        const Toast = Swal.mixin({

            toast: true,

            position: "top-end",

            showConfirmButton: false,

            timer: 3500,

            timerProgressBar: true,

            didOpen: (toast) => {

                toast.addEventListener("mouseenter", Swal.stopTimer);

                toast.addEventListener("mouseleave", Swal.resumeTimer);

            }

        });

        return Toast.fire({

            icon: tipo,

            title: mensagem

        });

    }

};