// A UTC browser would mask accidentally formatting a UTC picker in local time.
process.env.TZ = 'America/Sao_Paulo';

module.exports = {
  // Jest configuration provided by Grafana scaffolding
  ...require('./.config/jest.config'),
};
