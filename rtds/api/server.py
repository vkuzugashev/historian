import json
import os
import sys
import tempfile
from flask import Flask, Response, request, jsonify, send_file
from flask_swagger import swagger
from flask_swagger_ui import get_swaggerui_blueprint
from werkzeug.utils import secure_filename
import multiprocessing as mp
from dotenv import load_dotenv

load_dotenv()

sys.path.extend(['.','..'])

from loggers import logger
from configs import config_ods
from store import sqldb as store
from models.command import CommandEnum, Command
from api import security

app = Flask(__name__)

API_PORT = int(os.getenv('API_PORT', '5001'))


@app.before_request
def auth_gate():
    """JWT от services/auth на управляющих эндпоинтах (AUTH_ENABLED).

    Открыто всегда: /api/state, /api/current, /api/history, GET
    /api/tags/<name>, /spec, /api/docs. 401 — нет/плохой токен,
    403 — нет scope. См. api/security.py.
    """
    try:
        claims = security.check(request.headers.get('Authorization'),
                                request.path, request.method)
    except security.AuthError as exc:
        app.logger.warning(f'auth denied {request.method} {request.path}: {exc}')
        return {'error': str(exc)}, exc.status
    if claims:
        request.jwt_claims = claims
        app.logger.info(f'auth ok {request.method} {request.path}: '
                        f'sub={claims.get("sub")} rev-jti={claims.get("jti")}')


# Очередь для обмена данными между процессами
API_COMMAND_QUEUE: mp.Queue = None

# Путь для сохранения загруженных файлов
UPLOAD_FOLDER = "uploads"
ALLOWED_EXTENSIONS = {"ods"}

app.config["UPLOAD_FOLDER"] = UPLOAD_FOLDER

SWAGGER_URL = '/api/docs'  # URL for exposing Swagger UI (without trailing '/')
API_URL = '/spec'  # Our API url (can of course be a local resource)

@app.route(API_URL)
def spec():
    swag = swagger(app)
    swag['info']['version'] = '1.0'
    swag['info']['title'] = 'RTDS API'
    return jsonify(swag)


# Call factory function to create our blueprint
swaggerui_blueprint = get_swaggerui_blueprint(
    SWAGGER_URL,  # Swagger UI static files will be mapped to '{SWAGGER_URL}/dist/'
    API_URL,
    config={  # Swagger UI config overrides
        'app_name': "RTDS API"
    },
    # oauth_config={  # OAuth config. See https://github.com/swagger-api/swagger-ui#oauth2-configuration .
    #    'clientId': "your-client-id",
    #    'clientSecret': "your-client-secret-if-required",
    #    'realm': "your-realms",
    #    'appName': "your-app-name",
    #    'scopeSeparator': " ",
    #    'additionalQueryStringParams': {'test': "hello"}
    # }
)

app.register_blueprint(swaggerui_blueprint)

# связываем приложение и экземпляр SQLAlchemy
#db.init_app(app)

@app.route('/api/config', methods=['GET'])
def get_config():
    """
        Get RTDS config
        ---
        tags:
          - config
        responses:
          200:
            description: config get success
          404:
            description: config not found
    """
    app.logger.debug(f'get_config')
    try:
        connectors, tags, scripts = store.export_config()
        # версия загруженной конфигурации — на отдельной закладке Meta
        meta = store.get_meta()
        # получить имя временного файла
        config_file_path = tempfile.gettempdir() + "/config.ods"
        config_ods.export_to_file(connectors, tags, scripts, config_file_path,
                                  meta=meta)
        if os.path.exists(config_file_path):
            # выгрузить файл клиенту
            if request.method == 'GET':
                return send_file(
                    path_or_file  = config_file_path,
                    mimetype      ='application/vnd.oasis.opendocument.spreadsheet',
                    as_attachment =True,
                    download_name ='config.ods'
                )
        else:
            return {'error': 'Fail create config'}, 400
    except Exception as err:
        app.logger.error(f'{err}')
        error_message = err.args[0]
        return {'error': error_message}, 400

# Проверка расширения файла
def allowed_file(filename):
    return "." in filename and filename.rsplit(".", 1)[1].lower() in ALLOWED_EXTENSIONS

@app.route('/api/config', methods=['POST'])
def set_config():
    """
        Set config
        ---
        tags:
          - config
        parameters:
          - name: config_file
            in: formData
            type: file
            description: Path to config file
        responses:
          201:
            description: Config set success
    """
   
    try:
        file = request.files["config_file"]
          # Проверяем имя файла
        if file.filename == "":
          return {"error": "No selected file"}, 400

        # Проверяем расширение
        if not allowed_file(file.filename):
          return {"error": "Invalid file type"}, 400

        # Сохраняем файл
        filename = secure_filename(file.filename)
        os.makedirs(app.config["UPLOAD_FOLDER"], exist_ok=True)
        configFile = os.path.join(app.config["UPLOAD_FOLDER"], filename)
        file.save(configFile)

        # Загрузка файла (лист Meta с версией реестра — 4-е значение)
        connectors, tags, scripts, meta = config_ods.load_from_file(configFile)
        store.set_config(connectors, tags, scripts, meta=meta)

        # автоматически перезапускаем коннекторы с новой конфигурацией:
        # применяет исправленный конфиг и снимает карантин с починенных коннекторов
        reload_scheduled = False
        if API_COMMAND_QUEUE is not None:
            API_COMMAND_QUEUE.put(Command(CommandEnum.RELOAD))
            reload_scheduled = True
        else:
            app.logger.warning('API_COMMAND_QUEUE is not set: config saved, but reload not triggered')

        return {"status": "ok",
                "config_version": (meta or {}).get('registry_rev'),
                "reload": "scheduled" if reload_scheduled else "skipped"}, 201
    except Exception as err:
        app.logger.error(f'{err}')
        error_message = err.args[0]
        return {'error': error_message}, 400

@app.route('/api/config/reload', methods=['POST'])
def reload():
    """
        RTDS metadata reload
        ---
        tags:
          - config
        responses:
          200:
            description: RTDS config reload success
    """
    if API_COMMAND_QUEUE:
      API_COMMAND_QUEUE.put(Command(CommandEnum.RELOAD))
      return {'status': 'OK'}
    else:
      return {'error': 'API_COMMAND_QUEUE not defined'}, 400

@app.route('/api/connectors/<name>/restart', methods=['POST'])
def connector_restart(name):
    """
        Restart a single connector by name (also clears its quarantine and resets restart budget)
        ---
        tags:
          - connectors
        parameters:
          - name: name
            in: path
            type: string
            required: true
            description: Connector name
        responses:
          200:
            description: Restart command scheduled
          400:
            description: API_COMMAND_QUEUE not defined
    """
    if API_COMMAND_QUEUE:
      API_COMMAND_QUEUE.put(Command(CommandEnum.RESTART_CONNECTOR, {'name': name}))
      return {'status': 'OK', 'connector': name, 'restart': 'scheduled'}
    else:
      return {'error': 'API_COMMAND_QUEUE not defined'}, 400

@app.route('/api/config/clear', methods=['POST'])
def clear():
    """
        RTDS clear all metadata and history
        ---
        tags:
          - config
        responses:
          200:
            description: RTDS clear success
    """
    if API_COMMAND_QUEUE:
      API_COMMAND_QUEUE.put(Command(CommandEnum.CLEAR))
      return {'status': 'OK'}
    else:
      return {'error': 'API_COMMAND_QUEUE not defined'}, 400

@app.route('/api/history/<start_time>/<size>', methods=['GET'])
def get_history(start_time, size):
    """
        Get RTDS history tag values
        ---
        tags:
          - tag values
        parameters:
          - name: start_time
            in: path
            type: string
            description: дата начала выборки
          - name: size
            in: path
            type: integer
            description: количество записей
        responses:
          200:
            description: get success
          404:
            description: not found
    """
    app.logger.debug(f'get_history {start_time} {size}')

    try:
        def generator():
          first = True
          yield "["
          for item in store.get_history(start_time, size):
            if first:              
              first = False
            else:
              yield ","
            yield json.dumps(item)
          yield "]"        
        return Response(generator(), mimetype='application/json')
        
    except Exception as err:
        app.logger.error(f'{err}')
        error_message = err.args[0]
        return {'error': error_message}, 400

@app.route('/api/current', methods=['GET'])
def get_current():
    """
        Get RTDS current tag values
        ---
        tags:
          - tag values
        responses:
          200:
            description: get success
          404:
            description: not found
    """
    
    app.logger.debug(f'get_current values')

    try:
        def generator():
          first = True
          yield "["
          for item in store.get_current():
            if first:        
              first = False
            else:
              yield ","
            yield json.dumps(item)
          yield "]"
        return Response(generator(), mimetype='application/json')
        
    except Exception as err:
        app.logger.error(f'{err}')
        error_message = err.args[0]
        return {'error': error_message}, 400

@app.route('/api/state', methods=['GET'])
def get_state():
    """
        Get RTDS current state
        ---
        tags:
          - state
        responses:
          200:
            description: get success
          404:
            description: not found
    """
    
    app.logger.debug(f'get_state values')

    try:
        def generator():
          first = True
          yield "["
          for item in store.get_state():
            if first:        
              first = False
            else:
              yield ","
            yield json.dumps(item)
          yield "]"
        return Response(generator(), mimetype='application/json')
        
    except Exception as err:
        app.logger.error(f'{err}')
        error_message = err.args[0]
        return {'error': error_message}, 400

@app.route('/api/tags/<name>', methods=['GET'])
def get_tag_current(name):
    """
        Get current value of a single tag by name
        ---
        tags:
          - tag values
        parameters:
          - name: name
            in: path
            type: string
            required: true
            description: tag name (== tag_id)
        responses:
          200:
            description: get success
          404:
            description: tag not found
    """
    app.logger.debug(f'get_tag_current {name}')
    try:
        for item in store.get_current():
            if item.get('id') == name:
                result = dict(item)
                result['name'] = item.get('id')
                return result, 200
        return {'error': f'tag "{name}" not found'}, 404
    except Exception as err:
        app.logger.error(f'{err}')
        return {'error': str(err)}, 400

@app.route('/api/tags/<name>', methods=['POST'])
def set_tag_value(name):
    """
        Write a tag value by name (async: queued to the connector write path)
        ---
        tags:
          - tag values
        parameters:
          - name: name
            in: path
            type: string
            required: true
            description: tag name (== tag_id)
        responses:
          202:
            description: write accepted and scheduled
          400:
            description: bad request
          404:
            description: API_COMMAND_QUEUE not defined
    """
    app.logger.debug(f'set_tag_value {name}')
    if API_COMMAND_QUEUE is None:
        return {'error': 'API_COMMAND_QUEUE not defined'}, 404
    try:
        data = request.get_json(silent=True) or {}
        if 'value' not in data:
            return {'error': 'missing "value" in request body'}, 400
        API_COMMAND_QUEUE.put(Command(CommandEnum.WRITE, {'name': name, 'value': data.get('value')}))
        return {'status': 'accepted', 'tag': name}, 202
    except Exception as err:
        app.logger.error(f'{err}')
        return {'error': str(err)}, 400

def run(log_queue=None, api_queue=None, metrics_queue=None):
   global API_COMMAND_QUEUE   
   
   API_COMMAND_QUEUE = api_queue
   
   custom_logger = logger.get_logger('api', log_queue)
   # Замена логгера Flask
   app.logger.handlers.clear()  # убираем дефолтные хэндлеры
   app.logger = custom_logger
   app.logger.propagate = False  # важно: не дублировать в root-логгер
   app.run(host='0.0.0.0', port=API_PORT)

if __name__ == '__main__':
  run()
