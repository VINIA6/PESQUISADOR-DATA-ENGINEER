import os
import jwt
import datetime
from flask import request, jsonify

class AuthController:
    def login(self):
        auth = request.get_json()

        if not auth or not auth.get('username') or not auth.get('password'):
            return jsonify({'message': 'Could not verify'}), 401, {'WWW-Authenticate': 'Basic realm="Login required!"'}

        username = auth.get('username')
        password = auth.get('password')

        api_user = os.getenv('API_USER')
        api_password = os.getenv('API_PASSWORD')

        if username == api_user and password == api_password:
            token = jwt.encode({
                'user': username,
                'exp': datetime.datetime.utcnow() + datetime.timedelta(minutes=30)
            }, os.getenv('JWT_SECRET_KEY'), algorithm='HS256')

            return jsonify({'token': token})

        return jsonify({'message': 'Could not verify'}), 401, {'WWW-Authenticate': 'Basic realm="Login required!"'}
