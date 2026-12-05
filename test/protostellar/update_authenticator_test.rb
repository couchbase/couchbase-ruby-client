# frozen_string_literal: true

#  Copyright 2026. Couchbase, Inc.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

require "test_helper"

module Couchbase
  module Protostellar
    class UpdateAuthenticatorTest < Minitest::Test
      include TestUtilities

      def setup
        skip("#{name}: only for the #{Couchbase::Protostellar::NAME} protocol") unless env.protostellar?

        connect
        @collection = @cluster.bucket(env.bucket).default_collection
        @doc_id = uniq_id(:update_authenticator)
        @collection.upsert(@doc_id, {"foo" => "bar"})
      end

      def teardown
        disconnect
      end

      def test_update_authenticator_replaces_credentials
        @cluster.update_authenticator(PasswordAuthenticator.new(env.username, "wrong-#{env.password}"))

        assert_raises(Couchbase::Error::AuthenticationFailure) { @collection.get(@doc_id) }

        assert_nil @cluster.update_authenticator(PasswordAuthenticator.new(env.username, env.password))

        assert_equal({"foo" => "bar"}, @collection.get(@doc_id).content)
      end

      def test_update_authenticator_rejects_unsupported_authenticators
        assert_raises(Couchbase::Error::FeatureNotAvailable) do
          @cluster.update_authenticator(CertificateAuthenticator.new("cert.pem", "key.pem"))
        end
        assert_raises(Couchbase::Error::FeatureNotAvailable) do
          @cluster.update_authenticator(JWTAuthenticator.new("token"))
        end
        assert_raises(ArgumentError) { @cluster.update_authenticator("password") }
      end
    end
  end
end
