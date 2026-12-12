import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif

public enum JSONValue: Codable, Sendable {
    case null
    case bool(Bool)
    case integer(Int64)
    case unsigned(UInt64)
    case number(Double)
    case string(String)
    case array([JSONValue])
    case object([String: JSONValue])

    public init(from decoder: Decoder) throws {
        let container = try decoder.singleValueContainer()
        if container.decodeNil() { self = .null }
        else if let value = try? container.decode(Bool.self) { self = .bool(value) }
        else if let value = try? container.decode(Int64.self) { self = .integer(value) }
        else if let value = try? container.decode(UInt64.self) { self = .unsigned(value) }
        else if let value = try? container.decode(Double.self) { self = .number(value) }
        else if let value = try? container.decode(String.self) { self = .string(value) }
        else if let value = try? container.decode([JSONValue].self) { self = .array(value) }
        else { self = .object(try container.decode([String: JSONValue].self)) }
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.singleValueContainer()
        switch self {
        case .null: try container.encodeNil()
        case .bool(let value): try container.encode(value)
        case .integer(let value): try container.encode(value)
        case .unsigned(let value): try container.encode(value)
        case .number(let value): try container.encode(value)
        case .string(let value): try container.encode(value)
        case .array(let value): try container.encode(value)
        case .object(let value): try container.encode(value)
        }
    }
}

public enum APIClientError: Error, Sendable {
    case invalidURL
    case invalidPathParameter
    case missingIdempotencyKey
    case invalidResponse
    case http(status: Int, body: Data)
    case api(code: String, message: String, traceID: String?, body: Data)
}

public struct APIClient: Sendable {
    public let baseURL: URL
    public let session: URLSession
    public let defaultHeaders: [String: String]

    public init(baseURL: URL, session: URLSession = .shared, headers: [String: String] = [:]) {
        self.baseURL = baseURL
        self.session = session
        self.defaultHeaders = headers
    }

    fileprivate static func value<T: Encodable>(_ value: T) throws -> JSONValue {
        try JSONDecoder().decode(JSONValue.self, from: JSONEncoder().encode(value))
    }

    fileprivate static func wireString(_ value: JSONValue) throws -> String? {
        switch value {
        case .null: return nil
        case .string(let value): return value
        default: return String(decoding: try JSONEncoder().encode(value), as: UTF8.self)
        }
    }

    fileprivate static func pathSegment(_ value: String) -> String {
        let allowed = CharacterSet(charactersIn: "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
        // Encode dot segments so request URL handling can't resolve them as relative paths.
        if value == "." || value == ".." { return value.replacingOccurrences(of: ".", with: "%2E") }
        return value.addingPercentEncoding(withAllowedCharacters: allowed) ?? ""
    }

    fileprivate static func pathParameter<T: Encodable>(_ value: T) throws -> String {
        let encoded = try Self.value(value)
        switch encoded {
        case .null, .array, .object: throw APIClientError.invalidPathParameter
        default:
            guard let text = try wireString(encoded), !text.isEmpty else {
                throw APIClientError.invalidPathParameter
            }
            return pathSegment(text)
        }
    }

    fileprivate static func append<T: Encodable>(
        _ name: String, value: T, to items: inout [URLQueryItem]
    ) throws {
        let encoded = try Self.value(value)
        let values: [JSONValue]
        if case .array(let array) = encoded { values = array }
        else { values = [encoded] }
        for value in values {
            if let text = try wireString(value) {
                items.append(URLQueryItem(name: name, value: text))
            }
        }
    }

    fileprivate func buildRequest(
        method: String,
        path: String,
        query: [URLQueryItem] = [],
        headers: [String: String],
        json: [String: JSONValue]? = nil,
        form: [URLQueryItem]? = nil,
        websocket: Bool = false
    ) throws -> URLRequest {
        guard var url = URLComponents(url: baseURL, resolvingAgainstBaseURL: true),
              let scheme = url.scheme?.lowercased(),
              url.host != nil else {
            throw APIClientError.invalidURL
        }
        switch (scheme, websocket) {
        case ("http", true): url.scheme = "ws"
        case ("https", true): url.scheme = "wss"
        case ("ws", true), ("wss", true), ("http", false), ("https", false): break
        default: throw APIClientError.invalidURL
        }
        var basePath = url.percentEncodedPath
        while basePath.hasSuffix("/") { basePath.removeLast() }
        url.percentEncodedPath = basePath + path
        if !query.isEmpty {
            url.percentEncodedQuery = ((url.queryItems ?? []) + query)
                .map { Self.pathSegment($0.name) + "=" + Self.pathSegment($0.value ?? "") }
                .joined(separator: "&")
        }
        url.fragment = nil
        guard let result = url.url else { throw APIClientError.invalidURL }
        var request = URLRequest(url: result)
        request.httpMethod = method
        for (name, value) in defaultHeaders { request.setValue(value, forHTTPHeaderField: name) }
        for (name, value) in headers { request.setValue(value, forHTTPHeaderField: name) }
        if let form {
            request.httpBody = Data(form.map {
                Self.pathSegment($0.name) + "=" + Self.pathSegment($0.value ?? "")
            }.joined(separator: "&").utf8)
            request.setValue("application/x-www-form-urlencoded", forHTTPHeaderField: "Content-Type")
        } else if let json {
            request.httpBody = try JSONEncoder().encode(json)
            request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        }
        return request
    }

    fileprivate func send(_ request: URLRequest, expectedStatus: Int) async throws -> Data {
        let (data, response) = try await session.data(for: request)
        guard let http = response as? HTTPURLResponse else { throw APIClientError.invalidResponse }
        guard (200..<300).contains(http.statusCode) || http.statusCode == expectedStatus else {
            throw APIClientError.http(status: http.statusCode, body: data)
        }
        return data
    }

    fileprivate static func decode<T: Decodable>(_ type: T.Type, from data: Data) throws -> T {
        let decoder = JSONDecoder()
        if let value = try? decoder.decode(JSONValue.self, from: data),
           case .object(let object) = value,
           let dataValue = object["data"],
           case .string(let message)? = object["msg"],
           let codeValue = object["code"],
           let code = try Self.wireString(codeValue) {
            if code != "0" {
                let traceID = try object["trace_id"].flatMap { try Self.wireString($0) }
                throw APIClientError.api(code: code, message: message, traceID: traceID, body: data)
            }
            return try decoder.decode(type, from: JSONEncoder().encode(dataValue))
        }
        return try decoder.decode(type, from: data)
    }
}
