from flask import Flask, request, jsonify

app = Flask(__name__)
store = {}

@app.route('/data/<key>', methods=['PUT'])
def put_value(key):
    if not request.is_json:
        return 'Bad Request: Expecting JSON', 400
    data = request.get_json()
    if 'value' not in data:
        return 'Bad Request: Missing "value" key', 400

    status_code = 201 if key not in store else 200
    store[key] = data['value']
    return f'PUT {key}', status_code

@app.route('/data/<key>', methods=['GET'])
def get_value(key):
    if key not in store:
        return 'Not Found', 404
    return jsonify({'value': store[key]}), 200

@app.route('/data/<key>', methods=['DELETE'])
def delete_value(key):
    if key not in store:
        return 'Not Found', 404
    del store[key]
    return f'DELETE {key}', 200

@app.route('/data', methods=['GET'])
def get_all():
    return jsonify(store), 200

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8081, threaded=True)
 