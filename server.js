const Fastify = require('fastify');
const WebSocket = require('@fastify/websocket');
const formBody = require('@fastify/formbody');
const WebSocketClient = require('ws');
require('dotenv').config();

const fastify = Fastify({ logger: true });

fastify.register(WebSocket);
fastify.register(formBody);

const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const SYSTEM_MESSAGE = 'Say "Guardian System Online" and then wait for input.';
const VOICE = 'alloy';

if (!OPENAI_API_KEY) {
  console.error('Missing OPENAI_API_KEY in .env');
  process.exit(1);
}

// Root route for health check
fastify.get('/', async (request, reply) => {
  return { status: 'Guardian Server Online' };
});

// Handle incoming calls from Twilio
fastify.post('/incoming-call', async (request, reply) => {
  const twiml = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Connect>
        <Stream url="wss://${request.headers.host}/media-stream" />
    </Connect>
</Response>`;

  reply.type('text/xml').send(twiml);
});

// WebSocket route for media stream
fastify.register(async (fastify) => {
  fastify.get('/media-stream', { websocket: true }, (connection, req) => {
    console.log('Stream Started');

    const openAiWs = new WebSocketClient('wss://api.openai.com/v1/realtime?model=gpt-4o-realtime-preview-2024-10-01', {
      headers: {
        Authorization: `Bearer ${OPENAI_API_KEY}`,
        "OpenAI-Beta": "realtime=v1"
      }
    });

    let streamSid = null;

    openAiWs.on('open', () => {
      console.log('OpenAI Connected');

      // Initialize session
      const sessionUpdate = {
        type: 'session.update',
        session: {
          turn_detection: { type: 'server_vad' },
          input_audio_format: 'g711_ulaw',
          output_audio_format: 'g711_ulaw',
          voice: VOICE,
          instructions: SYSTEM_MESSAGE,
          modalities: ["text", "audio"],
          temperature: 0.8,
        }
      };
      openAiWs.send(JSON.stringify(sessionUpdate));
    });

    openAiWs.on('message', (data) => {
      try {
        const response = JSON.parse(data);

        if (response.type === 'session.updated') {
          console.log('Session Updated:', response);
        }

        if (response.type === 'response.audio.delta' && response.delta) {
          const audioDelta = {
            event: 'media',
            streamSid: streamSid,
            media: {
              payload: response.delta
            }
          };
          connection.socket.send(JSON.stringify(audioDelta));
        }
      } catch (e) {
        console.error('Error parsing OpenAI message:', e, data);
      }
    });

    openAiWs.on('error', (error) => {
      console.error('OpenAI WebSocket Error:', error);
    });

    openAiWs.on('close', () => {
      console.log('OpenAI Disconnected');
      connection.socket.close();
    });

    connection.socket.on('message', (message) => {
      try {
        const data = JSON.parse(message);

        if (data.event === 'start') {
          streamSid = data.start.streamSid;
          console.log('Incoming Stream Started:', streamSid);
        } else if (data.event === 'media' && openAiWs.readyState === WebSocketClient.OPEN) {
          const audioAppend = {
            type: 'input_audio_buffer.append',
            audio: data.media.payload
          };
          openAiWs.send(JSON.stringify(audioAppend));
        } else if (data.event === 'stop') {
          console.log('Stream Stopped');
          openAiWs.close();
        }
      } catch (e) {
        console.error('Error parsing Twilio message:', e, message);
      }
    });

    connection.socket.on('close', () => {
      console.log('Twilio Disconnected');
      if (openAiWs.readyState === WebSocketClient.OPEN) {
        openAiWs.close();
      }
    });
  });
});

const start = async () => {
  try {
    await fastify.listen({ port: 8080, host: '0.0.0.0' });
    console.log('Server listening on http://localhost:8080');
  } catch (err) {
    fastify.log.error(err);
    process.exit(1);
  }
};

start();
