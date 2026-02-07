/** @type {import('tailwindcss').Config} */
module.exports = {
  content: ["./index.html"],
  theme: {
    extend: {
      colors: {
        tidal: {
          900: "#0f172a",
          800: "#1e3a8a",
          700: "#1d4ed8",
          500: "#14b8a6",
          400: "#2dd4bf",
          300: "#5eead4",
          100: "#ccfbf1",
          50: "#f0fdfa",
        },
        foam: {
          50: "#ecfeff",
          100: "#cffafe",
          200: "#a5f3fc",
          300: "#67e8f9",
          400: "#22d3ee",
          500: "#06b6d4",
          600: "#0891b2",
          700: "#0e7490",
          800: "#155e75",
          900: "#164e63",
          950: "#083344",
        },
      },
    },
  },
  plugins: [],
};
