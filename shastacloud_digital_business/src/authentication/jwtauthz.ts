
type AuthzScopes = string[];
interface AuthzOptions {
  failWithError?: boolean;
  customScopeKey?: string;
  customUserKey?: string;
  checkAllScopes?: boolean;
}

export const jwtAuthz = (user: any, expectedScopes: AuthzScopes, options: AuthzOptions) => {
  if (!Array.isArray(expectedScopes)) {
    throw new Error(
      'Parameter expectedScopes must be an array of strings representing the scopes for the endpoint(s)'
    );
  }
  if (expectedScopes.length === 0) {
    return;
  }
  const err: any = {
    statusCode: 403,
    code: 1306,
    message: "You don't have sufficient permissions to perform this operation"
  }
  let userScopes: any = [];
  let scopeKey = 'scope';
  if (
    options &&
    options.customScopeKey != null &&
    typeof options.customScopeKey === 'string'
  ) {
    scopeKey = options.customScopeKey;
  }



  if (typeof user[scopeKey] === 'string') {
    userScopes = user[scopeKey].split(' ');
  } else if (Array.isArray(user[scopeKey])) {
    userScopes = user[scopeKey];
  } else {
    return err;
  }

  let allowed;
  if (options && options.checkAllScopes) {
    allowed = expectedScopes.every(scope => userScopes.includes(scope));
  } else {
    allowed = expectedScopes.some(scope => userScopes.includes(scope));
  }

  return allowed ? null : err;

};
