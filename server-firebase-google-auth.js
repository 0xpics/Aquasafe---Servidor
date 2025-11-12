const express = require('express');
const cors = require('cors');
const path = require('path');
const mqtt = require('mqtt');
const admin = require('firebase-admin');
const serviceAccount = require('./serviceAccountKey.json');

// ✅ INICIALIZAÇÃO IDÊNTICA ao servidor atual
admin.initializeApp({
    credential: admin.credential.cert(serviceAccount),
    databaseURL: "https://aquasafe-iot-default-rtdb.firebaseio.com"
});

const db = admin.firestore();
const rtdb = admin.database();
const app = express();
const PORT = process.env.PORT || 3000;

// ✅ MQTT - Conecta aos SEUS brokers atuais
const MQTT_BROKERS = [
    'mqtt://10.213.180.207:1883',  // SEU broker local atual
    'mqtt://localhost:1883'        // Fallback
];
let mqttClient = null;

app.use(cors());
app.use(express.json());
app.use(express.static('public'));

// ✅ FUNÇÃO: Processa dados do SEU ESP32 atual
async function processSensorData(data) {
    try {
        // ✅ BUSCA o MESMO dispositivo do sistema atual
        const dispositivoSnapshot = await db.collection('dispositivos')
            .where('nome_dispositivo', '==', 'ESP32_Firebase')
            .limit(1)
            .get();

        let dispositivoId;
        if (dispositivoSnapshot.empty) {
            // ✅ CRIA dispositivo igual ao seu sistema atual
            const newDevice = await db.collection('dispositivos').add({
                nome_dispositivo: 'ESP32_Firebase',
                localizacao: 'Laboratório Firebase',
                status: 'ativo',
                data_instalacao: admin.firestore.FieldValue.serverTimestamp(),
                usuario_id: 'e0Fc6cspQu64bj1VxI0k' // SEU usuário admin atual
            });
            dispositivoId = newDevice.id;
        } else {
            dispositivoId = dispositivoSnapshot.docs[0].id;
        }

        // ✅ CALCULA qualidade igual ao seu sistema
        const qualidadeAgua = getQualidadeAgua(data.ph, data.turbidity.value, data.conductivity.tds);

        // ✅ SALVA na MESMA collection 'leituras_sensores'
        const leituraData = {
            // ✅ CAMPOS EXISTENTES (igual ao seu sistema)
            dispositivo_id: dispositivoId,
            valor_ph: parseFloat(data.ph),
            valor_turbidez: parseFloat(data.turbidity.value),
            valor_tds: parseFloat(data.conductivity.tds),
            qualidade_agua: qualidadeAgua,
            timestamp: admin.firestore.FieldValue.serverTimestamp(),
            status_turbidez: data.turbidity.status,
            voltage_turbidez: parseFloat(data.turbidity.voltage || 0),
            conductivity_ec: parseFloat(data.conductivity.ec || 0),
            temperatura_agua: 25.0,

            // ✅ NOVOS CAMPOS (preparam para multi-tenant)
            empresa_id: data.empresaId || 'default',     // Novo
            cliente_id: data.clienteId || 'default',     // Novo
            usuario_id: 'e0Fc6cspQu64bj1VxI0k'          // Seu admin atual
        };

        const leituraRef = await db.collection('leituras_sensores').add(leituraData);

        // ✅ ATUALIZA Realtime Database (MESMA estrutura)
        await rtdb.ref('ultima_leitura').set({
            ...leituraData,
            id: leituraRef.id,
            timestamp_server: Date.now()
        });

        // ✅ ATUALIZA dispositivo (MESMA lógica)
        await db.collection('dispositivos').doc(dispositivoId).update({
            ultima_comunicacao: admin.firestore.FieldValue.serverTimestamp(),
            ultima_leitura_id: leituraRef.id
        });

        // ✅ CRIA alertas (MESMA lógica)
        await checkAndCreateAlerts(data, dispositivoId, leituraRef.id);

        console.log('✅ Dados processados - Compatível com sistema atual');

    } catch (error) {
        console.error('❌ Erro ao processar dados:', error);
    }
}

// ✅ FUNÇÃO: Sistema de alertas IDÊNTICO ao atual
async function checkAndCreateAlerts(data, dispositivoId, leituraId) {
    const alertas = [];

    if (data.ph < 6.5) {
        alertas.push({
            tipo_alerta: 'ph_baixo',
            descricao: `pH muito baixo: ${data.ph.toFixed(2)}. Ideal: 6.5-8.5`,
            nivel: data.ph < 5.5 ? 'critico' : 'alto'
        });
    } else if (data.ph > 8.5) {
        alertas.push({
            tipo_alerta: 'ph_alto',
            descricao: `pH muito alto: ${data.ph.toFixed(2)}. Ideal: 6.5-8.5`,
            nivel: data.ph > 9.0 ? 'critico' : 'alto'
        });
    }

    if (data.turbidity.value > 30) {
        alertas.push({
            tipo_alerta: 'turbidez_alta',
            descricao: `Turbidez elevada: ${data.turbidity.value.toFixed(1)}%`,
            nivel: data.turbidity.value > 60 ? 'critico' : 'medio'
        });
    }

    if (data.conductivity.tds > 1000) {
        alertas.push({
            tipo_alerta: 'tds_alto',
            descricao: `TDS muito alto: ${data.conductivity.tds.toFixed(1)} ppm`,
            nivel: 'alto'
        });
    }

    for (const alerta of alertas) {
        const alertaData = {
            // ✅ ESTRUTURA IDÊNTICA aos seus alertas atuais
            dispositivo_id: dispositivoId,
            leitura_id: leituraId,
            tipo_alerta: alerta.tipo_alerta,
            descricao: alerta.descricao,
            nivel: alerta.nivel,
            resolvido: false,
            timestamp_alerta: admin.firestore.FieldValue.serverTimestamp(),

            // ✅ NOVOS CAMPOS (multi-tenant)
            empresa_id: 'default',
            cliente_id: 'default'
        };

        await db.collection('alertas').add(alertaData);
        await rtdb.ref('alertas_ativos').push(alertaData);

        console.log('⚠️ Alerta criado:', alerta.descricao);
    }
}

// ✅ FUNÇÃO: Calcula qualidade IGUAL ao seu sistema
function getQualidadeAgua(ph, turbidez, tds) {
    let pontos = 0;
    if (ph >= 6.5 && ph <= 8.5) pontos += 2;
    else if (ph >= 6.0 && ph <= 9.0) pontos += 1;
    if (turbidez < 10) pontos += 2;
    else if (turbidez < 30) pontos += 1;
    if (tds > 50 && tds < 500) pontos += 2;
    else if (tds >= 500 && tds < 1000) pontos += 1;
    if (pontos >= 5) return 'excelente';
    if (pontos >= 3) return 'boa';
    if (pontos >= 2) return 'regular';
    if (pontos >= 1) return 'ruim';
    return 'critica';
}

// ✅ MQTT - Escuta o MESMO tópico do seu ESP32
function setupMQTT() {
    mqttClient.subscribe(['aquasafe/sensor/data'], (err) => {
        if (err) console.error('❌ Erro ao inscrever:', err);
        else console.log('✅ Inscrito no tópico: aquasafe/sensor/data');
    });

    mqttClient.on('message', async (topic, message) => {
        try {
            const data = JSON.parse(message.toString());
            console.log(`📥 Dados do ESP32:`, data);
            await processSensorData(data);
        } catch (error) {
            console.error('❌ Erro ao processar mensagem MQTT:', error);
        }
    });
}

// ✅ CONEXÃO MQTT
async function connectToMQTT() {
    for (const brokerUrl of MQTT_BROKERS) {
        try {
            mqttClient = mqtt.connect(brokerUrl);
            await new Promise((resolve, reject) => {
                mqttClient.once('connect', resolve);
                mqttClient.once('error', reject);
                setTimeout(() => reject(new Error('Timeout')), 5000);
            });
            console.log(`✅ Conectado ao Broker: ${brokerUrl}`);
            setupMQTT();
            return;
        } catch (error) {
            console.log(`❌ Falha em ${brokerUrl}:`, error.message);
        }
    }
    console.log('⚠️ Nenhum broker MQTT disponível');
}

// ✅ APIs EXATAMENTE IGUAIS às atuais
app.get('/api/health', (req, res) => {
    res.json({
        status: 'online',
        mode: 'compatible',
        message: '100% compatível com sistema atual'
    });
});

app.get('/api/sensor-data/latest', async (req, res) => {
    try {
        const snapshot = await rtdb.ref('ultima_leitura').once('value');
        res.json({ data: snapshot.val() });
    } catch (error) {
        res.status(500).json({ error: 'Erro interno' });
    }
});

app.get('/api/sensor-data/history', async (req, res) => {
    try {
        const { limit = 50 } = req.query;
        const leiturasSnapshot = await db.collection('leituras_sensores')
            .orderBy('timestamp', 'desc')
            .limit(parseInt(limit))
            .get();

        const data = leiturasSnapshot.docs.map(doc => {
            const leitura = doc.data();
            return {
                id: doc.id,
                timestamp: leitura.timestamp?.toDate(),
                ph: leitura.valor_ph,
                turbidity: { value: leitura.valor_turbidez, status: leitura.status_turbidez },
                conductivity: { tds: leitura.valor_tds, ec: leitura.conductivity_ec },
                qualidade_agua: leitura.qualidade_agua
            };
        });

        res.json({ data: data.reverse() });
    } catch (error) {
        res.status(500).json({ error: 'Erro interno' });
    }
});

app.get('/api/alertas', async (req, res) => {
    try {
        const { limit = 10 } = req.query;
        const alertasSnapshot = await db.collection('alertas')
            .where('resolvido', '==', false)
            .orderBy('timestamp_alerta', 'desc')
            .limit(parseInt(limit))
            .get();

        const data = alertasSnapshot.docs.map(doc => ({
            id: doc.id,
            ...doc.data(),
            timestamp_alerta: doc.data().timestamp_alerta?.toDate()
        }));

        res.json({ data });
    } catch (error) {
        res.json({ data: [] });
    }
});

app.patch('/api/alertas/:id/resolver', async (req, res) => {
    try {
        const { id } = req.params;
        await db.collection('alertas').doc(id).update({
            resolvido: true,
            timestamp_resolucao: admin.firestore.FieldValue.serverTimestamp()
        });
        res.json({ success: true, message: 'Alerta resolvido' });
    } catch (error) {
        res.status(500).json({ error: 'Erro interno' });
    }
});

// ✅ INICIALIZAÇÃO
async function startServer() {
    await connectToMQTT();
    app.listen(PORT, () => {
        console.log(`🚀 Servidor COMPATÍVEL rodando na porta ${PORT}`);
        console.log(`✅ 100% compatível com ESP32 atual`);
        console.log(`✅ Mesmas collections e estruturas`);
        console.log(`✅ APIs idênticas às atuais`);
    });
}

startServer().catch(console.error);